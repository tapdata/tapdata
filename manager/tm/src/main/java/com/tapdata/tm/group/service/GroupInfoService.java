package com.tapdata.tm.group.service;

import com.mongodb.ConnectionString;
import com.mongodb.client.result.UpdateResult;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Field;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.base.service.BaseService;
import cn.hutool.core.date.DateUtil;
import com.tapdata.manager.common.utils.StringUtils;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.schema.DataSourceDefinitionDto;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.base.dto.BaseDto;
import com.tapdata.tm.commons.task.dto.ImportModeEnum;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.vo.SyncObjects;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.commons.util.ThrowableUtils;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.ds.entity.DataSourceEntity;
import com.tapdata.tm.ds.service.impl.DataSourceService;
import com.tapdata.tm.group.dto.*;
import com.tapdata.tm.group.entity.GroupInfoEntity;
import com.tapdata.tm.group.handler.ResourceHandler;
import com.tapdata.tm.group.handler.ResourceHandlerRegistry;
import com.tapdata.tm.group.constant.GroupConstants;
import com.tapdata.tm.group.repostitory.GroupInfoRepository;
import com.tapdata.tm.group.service.git.GitBaseService;
import com.tapdata.tm.group.service.git.GitService;
import com.tapdata.tm.group.service.git.GitServiceRouter;
import com.tapdata.tm.group.service.transfer.GroupExportRequest;
import com.tapdata.tm.group.service.transfer.GroupImportRequest;
import com.tapdata.tm.group.service.transfer.GroupTransferStrategy;
import com.tapdata.tm.group.service.transfer.GroupTransferStrategyRegistry;
import com.tapdata.tm.group.service.transfer.GroupTransferType;
import com.tapdata.tm.group.vo.*;
import com.tapdata.tm.inspect.constant.InspectStatusEnum;
import com.tapdata.tm.inspect.dto.InspectDto;
import com.tapdata.tm.inspect.service.InspectService;
import com.tapdata.tm.module.dto.ModulesDto;
import com.tapdata.tm.module.dto.ServingIndexImportResult;
import com.tapdata.tm.module.dto.ServingIndexLandingReport;
import com.tapdata.tm.module.dto.ServingIndexLandingWorkList;
import com.tapdata.tm.module.dto.ServingIndexPendingPlans;
import com.tapdata.tm.module.dto.ServingIndexPlanDiffs;
import com.tapdata.tm.module.dto.ServingIndexPreviewResult;
import com.tapdata.tm.modules.service.ModulesService;
import com.tapdata.tm.modules.vo.ModulesListVo;
import com.tapdata.tm.task.bean.TaskUpAndLoadDto;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.ds.service.impl.DataSourceDefinitionService;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.servingindex.ServingIndexLandingService;
import com.tapdata.tm.task.service.batchup.BatchUpChecker;
import com.tapdata.tm.task.utils.TaskConfigCompareUtil;
import com.tapdata.tm.task.utils.TaskDeletionState;
import com.tapdata.tm.utils.BeanUtil;
import com.tapdata.tm.metadatadefinition.dto.MetadataDefinitionDto;
import com.tapdata.tm.metadatadefinition.service.MetadataDefinitionService;
import com.tapdata.tm.utils.MongoUtils;
import com.tapdata.tm.utils.SpringContextHelper;
import lombok.AccessLevel;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.bson.types.ObjectId;
import org.jetbrains.annotations.NotNull;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Service;
import org.springframework.scheduling.annotation.Async;
import org.springframework.web.multipart.MultipartFile;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import jakarta.servlet.http.HttpServletResponse;
import org.bson.Document;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.*;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.springframework.data.mongodb.core.query.Update;
import com.tapdata.tm.roleMapping.dto.RoleMappingDto;
import com.tapdata.tm.user.dto.UserDto;
import com.tapdata.tm.user.entity.User;
import com.tapdata.tm.user.repository.UserRepository;
import com.tapdata.tm.role.dto.RoleDto;

import static com.tapdata.tm.ds.utils.DataSourceServiceUtil.isSslField;
import static com.tapdata.tm.ds.utils.DataSourceServiceUtil.redactSslValue;

@Service
@Slf4j
@Setter(onMethod_ = { @Autowired })
public class GroupInfoService extends BaseService<GroupInfoDto, GroupInfoEntity, ObjectId, GroupInfoRepository> {

    /**
     * Git 导出的超时（分钟），与 GitBaseService 用同一个配置项。
     * 超过这个时长还停在 exporting 的记录一律视为已死，不再阻塞后续导出。
     * 字段带默认值，是为了让 new 出来的实例（单测）也走 60 分钟而不是 0。
     *
     * <p><b>{@code @Setter(AccessLevel.NONE)} 不能去掉。</b>本类带类级
     * {@code @Setter(onMethod_ = { @Autowired })}，Lombok 会给每个实例字段生成一个标了
     * {@code @Autowired} 的 setter。对这个 int 字段就是 {@code setExportTimeoutMinutes(int)}，
     * 而 Spring 造不出 int 类型的 Bean —— TM 会在启动时直接失败，不是降级。
     * 那个 setter 由 Lombok 在编译期生成，源码里看不见，所以只能靠
     * GroupInfoServiceExportTimeoutTest#noAutowiredSetterTakesASimpleType 守着。
     * 往本类加任何 {@code @Value} 的简单类型字段，都要照此办理。</p>
     */
    @Value("${tm.group.git.export-timeout-minutes:60}")
    @Setter(AccessLevel.NONE)
    private int exportTimeoutMinutes = 60;

    /**
     * 用于导出文件的 Jackson ObjectMapper：
     * - INDENT_OUTPUT：格式化缩进，便于人工阅读和 diff
     * - SORT_PROPERTIES_ALPHABETICALLY + ORDER_MAP_ENTRIES_BY_KEYS：键排序固定，
     *   保证同样内容每次序列化结果一致，PR diff 只体现真实变更
     */
    private static final ObjectMapper EXPORT_MAPPER = new ObjectMapper()
            .enable(SerializationFeature.INDENT_OUTPUT)
            .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
            .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS);

    /** 用于生成 accessCode 等安全敏感令牌，避免使用 Math.random() 这类弱 PRNG。 */
    private static final SecureRandom SECURE_RANDOM = new SecureRandom();

    /**
     * 用于对比差异的 ObjectMapper：字段名字母排序 + 忽略 null 值，
     * 确保文件侧（NON_NULL 导出，无 null 字段）与 DB 侧（含 null 字段）在对比前归一化一致。
     */
    private static final ObjectMapper COMPARISON_MAPPER = new ObjectMapper()
            .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
            .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
            .setSerializationInclusion(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL);

    /** 所有集合通用的时间戳/操作人字段，每次保存都会变，导出时统一剔除避免 PR diff 噪音 */
    private static final Set<String> COMMON_VOLATILE_FIELDS = new HashSet<>(Arrays.asList(
            "last_updated", "lastUpdate", "last_user_name"
    ));

	/**
	 * 导出连接时需剔除的运行时/环境状态字段
	 */
	private static final Set<String> CONNECTION_EXPORT_EXCLUDED_FIELDS = new HashSet<>(Arrays.asList(
			"loadSchemaField", "loadSchemaTime", "testTime", "transformed", "alarmInfo", "status",
			"retry", "lastStatus", "nextRetry"
	));

	/**
	 * 导出任务时需剔除的运行时状态字段
	 */
	private static final Set<String> TASK_EXPORT_EXCLUDED_FIELDS = new HashSet<>(Arrays.asList(
			"currentEventTimestamp", "delayTime", "lastStartDate", "taskRecordId", "editVersion",
			"pageVersion", "transformUuid", "transformed", "skipErrorEvent", "resetFlag", "deleteFlag",
			"version", "resetTimes", "snapshotDoneAt", "stopedDate", "testTaskId", "transformTaskId", "stopRetryTimes",
			"functionRetryStatus", "taskRetryStartTime", "shareCdcStop", "shareCdcStopMessage", "errorEvents", "metricInfo"
	));

    /** 导出校验任务时需剔除的字段（空值无意义字段） */
    private static final Set<String> INSPECT_EXPORT_EXCLUDED_FIELDS = new HashSet<>(Arrays.asList(
            "byFirstCheckId"
    ));

    /**
     * BaseDto 中属于运行时环境的字段，嵌套子文档（如 gitInfo）导出时同样剔除，
     * 防止 MongoDB subdocument 的 id / 时间戳在每次保存后引起 PR diff 噪音。
     */
    private static final Set<String> BASE_DTO_VOLATILE_FIELDS = new HashSet<>(Arrays.asList(
            "id", "customId", "createTime", "last_updated", "lastUpdBy", "createUser", "permissionActions"
    ));

	public GroupInfoService(@NotNull GroupInfoRepository repository) {
		super(repository, GroupInfoDto.class, GroupInfoEntity.class);
	}

	public Supplier<GroupInfoDto> dataPermissionFindById(ObjectId groupId, Field fields) {
		return () -> {
			fields.put(BaseDto.FIELD_USER_ID, true);
			fields.put(DataPermissionHelper.FIELD_NAME, true);
			return findById(groupId, fields);
		};
	}

    private TaskService taskService;
    private ModulesService modulesService;
    private DataSourceService dataSourceService;
    private MetadataInstancesService metadataInstancesService;
    private DataSourceDefinitionService dataSourceDefinitionService;
    private GroupInfoRecordService groupInfoRecordService;
    private ResourceHandlerRegistry resourceHandlerRegistry;
    private InspectService inspectService;
    private GroupTransferStrategyRegistry transferStrategyRegistry;
	private GitServiceRouter gitServiceRouter;
    private MetadataDefinitionService metadataDefinitionService;
    private BatchUpChecker batchUpChecker;
    private com.tapdata.tm.roleMapping.service.RoleMappingService roleMappingService;
    private com.tapdata.tm.user.service.UserService userService;
    private UserRepository userRepository;
    private com.tapdata.tm.role.service.RoleService roleService;
    /** TAP-12057 · P3-1：API 导入落地服务型索引（Module 的 servingIndexes → 目标库建索引）。 */
    private ServingIndexLandingService servingIndexLandingService;

    @Override
    protected void beforeSave(GroupInfoDto dto, UserDetail userDetail) {
		checkGitInfoAndHandleUrl(dto);
		checkResourceExclusiveness(dto, dto.getId());
	}

	private static void checkGitInfoAndHandleUrl(GroupInfoDto dto) {
		GroupGitInfoDto gitInfo = dto.getGitInfo();
		if (null != gitInfo) {
			String repoUrl = gitInfo.getRepoUrl();
			// check repo url format
			// 1. not blank
			// 2. start with https://
			if (StringUtils.isBlank(repoUrl) || !repoUrl.startsWith("https://")) {
				throw new BizException("Group.GitInfo.RepoUrl.FormatError");
			}
			// Add .git as prefix if not exists
			if (!repoUrl.endsWith(".git")) {
				gitInfo.setRepoUrl(repoUrl + ".git");
			}
		}
	}

	@Override
	public UpdateResult update(Query query, GroupInfoDto dto) {
		checkGitInfoAndHandleUrl(dto);
		checkResourceExclusiveness(dto, dto.getId());
		return super.update(query, dto);
	}

	/**
	 * 校验 resourceItemList 中的 task/api 资源是否已存在于其他 group。
	 * MIGRATE_TASK、SYNC_TASK、MODULE 同一时刻只能属于一个 group。
	 *
	 * @param dto            待保存/更新的 GroupInfoDto
	 * @param excludeGroupId 更新时传入当前 group ID 以排除自身；创建时传 null
	 */
	private void checkResourceExclusiveness(GroupInfoDto dto, ObjectId excludeGroupId) {
		if (CollectionUtils.isEmpty(dto.getResourceItemList())) {
			return;
		}

		Set<ResourceType> exclusiveTypes = EnumSet.of(
				ResourceType.MIGRATE_TASK, ResourceType.SYNC_TASK, ResourceType.MODULE);

		// 保留 id -> type 映射，供后续查名称时判断用哪个服务
		Map<String, ResourceType> idToType = dto.getResourceItemList().stream()
				.filter(item -> item != null && exclusiveTypes.contains(item.getType())
						&& StringUtils.isNotBlank(item.getId()))
				.collect(Collectors.toMap(ResourceItem::getId, ResourceItem::getType, (a, b) -> a));

		if (idToType.isEmpty()) {
			return;
		}

		Criteria criteria = Criteria.where("resourceItemList.id").in(idToType.keySet())
				.and("is_deleted").ne(true);
		if (excludeGroupId != null) {
			criteria = criteria.and("_id").ne(excludeGroupId);
		}

		Query query = new Query(criteria).limit(1);
		GroupInfoDto conflictGroup = findOne(query);
		if (conflictGroup == null) {
			return;
		}

		Set<String> conflictGroupResourceIds = conflictGroup.getResourceItemList().stream()
				.filter(item -> item != null && StringUtils.isNotBlank(item.getId()))
				.map(ResourceItem::getId)
				.collect(Collectors.toSet());

		String conflictResourceId = idToType.keySet().stream()
				.filter(conflictGroupResourceIds::contains)
				.findFirst()
				.orElse("unknown");

		// 查询冲突资源的名称，给出更友好的错误提示
		String resourceName = resolveResourceName(conflictResourceId, idToType.get(conflictResourceId));

		throw new BizException("Group.Resource.AlreadyInGroup", resourceName, conflictGroup.getName());
	}

	private String resolveResourceName(String resourceId, ResourceType type) {
		try {
			if (type == ResourceType.MODULE) {
				List<ModulesDto> modules = modulesService.findAllModulesByIds(List.of(resourceId));
				if (CollectionUtils.isNotEmpty(modules) && StringUtils.isNotBlank(modules.get(0).getName())) {
					return modules.get(0).getName() + "(" + resourceId + ")";
				}
			} else if (type == ResourceType.MIGRATE_TASK || type == ResourceType.SYNC_TASK) {
				List<TaskDto> tasks = taskService.findAllTasksByIds(List.of(resourceId));
				if (CollectionUtils.isNotEmpty(tasks) && StringUtils.isNotBlank(tasks.get(0).getName())) {
					return tasks.get(0).getName() + "(" + resourceId + ")";
				}
			}
		} catch (Exception e) {
			log.warn("Failed to resolve resource name for id={}, type={}", resourceId, type, e);
		}
		return resourceId;
	}

	public Page<GroupInfoDto> groupList(Filter filter, UserDetail userDetail) {
        Map<String, Object> where = filter.getWhere();
        Map<String, Object> notDeleteMap = new HashMap<>();
        notDeleteMap.put("$ne", true);
        where.put("is_deleted", notDeleteMap);
        Page<GroupInfoDto> groupInfoDtoPage = super.find(filter, userDetail);

        Map<ResourceType, Set<String>> resourceIdsByType = extractResourceIdsByType(groupInfoDtoPage.getItems());

        // 通过资源处理器加载资源名称
        Map<ResourceType, Map<String, String>> nameMapsByType = new HashMap<>();
        for (Map.Entry<ResourceType, Set<String>> entry : resourceIdsByType.entrySet()) {
           ResourceHandler handler = resourceHandlerRegistry.getHandler(entry.getKey());
            if (handler != null && CollectionUtils.isNotEmpty(entry.getValue())) {
                List<?> resources = handler.loadResources(new ArrayList<>(entry.getValue()), userDetail);
                Map<String, String> nameMap = new HashMap<>();
                for (Object resource : resources) {
                    String id = getResourceId(resource);
                    String name = getResourceName(resource);
                    if (id != null && name != null) {
                        nameMap.put(id, name);
                    }
                }
                nameMapsByType.put(entry.getKey(), nameMap);
            }
        }

        // 为资源项设置名称
        for (GroupInfoDto groupInfoDto : groupInfoDtoPage.getItems()) {
            if (CollectionUtils.isNotEmpty(groupInfoDto.getResourceItemList())) {
                for (ResourceItem item : groupInfoDto.getResourceItemList()) {
                    if (item != null && item.getType() != null) {
                        Map<String, String> nameMap = nameMapsByType.get(item.getType());
                        if (nameMap != null && item.getId() != null) {
                            item.setName(nameMap.get(item.getId()));
                        }
                    }
                }
            }
        }
        // 查找 MIGRATE_TASK 和 SYNC_TASK 关联的校验任务，添加到 resourceItemList
//        Set<String> taskIds = new HashSet<>();
//        for (GroupInfoDto groupInfoDto : groupInfoDtoPage.getItems()) {
//            if (CollectionUtils.isNotEmpty(groupInfoDto.getResourceItemList())) {
//                for (ResourceItem item : groupInfoDto.getResourceItemList()) {
//                    if (item != null && item.getId() != null &&
//                            (ResourceType.MIGRATE_TASK.equals(item.getType()) || ResourceType.SYNC_TASK.equals(item.getType()))) {
//                        taskIds.add(item.getId());
//                    }
//                }
//            }
//        }
//        if (CollectionUtils.isNotEmpty(taskIds)) {
//            List<InspectDto> relatedInspects = inspectService.findByTaskIdList(new ArrayList<>(taskIds));
//            if (CollectionUtils.isNotEmpty(relatedInspects)) {
//                Map<String, List<InspectDto>> inspectsByFlowId = relatedInspects.stream()
//                        .filter(i -> i.getFlowId() != null && i.getId() != null)
//                        .collect(Collectors.groupingBy(InspectDto::getFlowId));
//                for (GroupInfoDto groupInfoDto : groupInfoDtoPage.getItems()) {
//                    if (CollectionUtils.isEmpty(groupInfoDto.getResourceItemList())) {
//                        continue;
//                    }
//                    Set<String> existingInspectIds = groupInfoDto.getResourceItemList().stream()
//                            .filter(item -> item != null && ResourceType.INSPECT_TASK.equals(item.getType()) && item.getId() != null)
//                            .map(ResourceItem::getId)
//                            .collect(Collectors.toSet());
//                    List<ResourceItem> newItems = new ArrayList<>();
//                    for (ResourceItem item : groupInfoDto.getResourceItemList()) {
//                        if (item == null || item.getId() == null) continue;
//                        if (!ResourceType.MIGRATE_TASK.equals(item.getType()) && !ResourceType.SYNC_TASK.equals(item.getType())) continue;
//                        List<InspectDto> inspects = inspectsByFlowId.get(item.getId());
//                        if (CollectionUtils.isEmpty(inspects)) continue;
//                        for (InspectDto inspectDto : inspects) {
//                            String inspectId = inspectDto.getId().toHexString();
//                            if (!existingInspectIds.contains(inspectId)) {
//                                ResourceItem newItem = new ResourceItem();
//                                newItem.setId(inspectId);
//                                newItem.setType(ResourceType.INSPECT_TASK);
//                                newItem.setName(inspectDto.getName());
//                                newItems.add(newItem);
//                                existingInspectIds.add(inspectId);
//                            }
//                        }
//                    }
//                    if (CollectionUtils.isNotEmpty(newItems)) {
//                        groupInfoDto.getResourceItemList().addAll(newItems);
//                    }
//                }
//            }
//        }
        return groupInfoDtoPage;
    }

    public void removeResourceReferences(List<String> resourceIds, UserDetail userDetail) {
        if (CollectionUtils.isEmpty(resourceIds)) {
            return;
        }
        List<ObjectId> cleanedIds = resourceIds.stream()
                .filter(StringUtils::isNotBlank)
                .distinct()
                .map(MongoUtils::toObjectId)
                .collect(Collectors.toList());
        if (CollectionUtils.isEmpty(cleanedIds)) {
            return;
        }
        try {
            Query query = new Query();
            Criteria resourceCriteria = Criteria.where("resourceItemList._id").in(cleanedIds);
            query.addCriteria(resourceCriteria);
            Update update = new Update()
                    .pull("resourceItemList", new Document("_id", new Document("$in", cleanedIds)));
            update(query, update, userDetail);
        } catch (Exception e) {
            log.warn("Failed to remove group resource references, ids={}", cleanedIds, e);
        }
    }

    /** 导出记录里那句「已强制脱敏」——用户明确要保真却被覆盖时写上，绝不静默（[ADR-0034] D2）。 */
    static final String MASK_FORCED_MESSAGE =
            "Secrets were removed from the package: this transfer type always masks them and cannot be overridden.";

    /**
     * 本次导出是否脱敏（[ADR-0034] D1/D2）——**导出脱敏与否的唯一判据**，别处不许再算一遍。
     *
     * FILE 默认保真（本地包要能直接搬到另一个环境用），可显式要求移除敏感信息；
     * GIT 一律脱敏，入参说什么都没用 —— 这是红线不是默认值：能被一个入参绕过，
     * 就等于明文凭据可以被推上 GitHub，而 git 历史永久留存、可被 fork/缓存。
     *
     * 意图取不到时（请求或传输类型为 null）按最保守的来：脱敏。
     */
    static boolean resolveMaskSecrets(ExportGroupRequest request) {
        if (request == null || request.getGroupTransferType() == null) {
            return true;
        }
        return request.getGroupTransferType().isForceMaskSecrets()
                || Boolean.TRUE.equals(request.getRemoveSensitiveData());
    }

    /**
     * 用户**明确要求保真**、却被通路的强制脱敏覆盖了吗？只有这种情况才有「被吞掉的请求」需要回告；
     * 压根没提要求的（{@code removeSensitiveData == null}）不算。
     */
    static boolean isMaskForciblyOverridden(ExportGroupRequest request) {
        return request != null
                && request.getGroupTransferType() != null
                && request.getGroupTransferType().isForceMaskSecrets()
                && Boolean.FALSE.equals(request.getRemoveSensitiveData());
    }

    public void exportGroupInfos(HttpServletResponse response, ExportGroupRequest exportGroupRequest, UserDetail user) {
		List<String> groupIds = exportGroupRequest.getGroupIds();
		Map<String, List<String>> groupResetTask = exportGroupRequest.getGroupResetTask();

        List<GroupInfoDto> groupInfos = loadGroupInfosByIds(groupIds, user);

        if (CollectionUtils.isEmpty(groupInfos)) {
            throw new BizException("GroupInfo.Not.Found");
        }

		// Check if any group is currently being exported via Git
		GroupTransferType groupTransferType = exportGroupRequest.getGroupTransferType();
		if (groupTransferType == GroupTransferType.GIT) {
			checkExportingGroups(groupIds, user);
		}

        // 脱敏与否在这里一次定死，往下只传结果（[ADR-0034] D1/D2）
        boolean maskSecrets = resolveMaskSecrets(exportGroupRequest);
        if (isMaskForciblyOverridden(exportGroupRequest)) {
            log.warn("Export via {} always masks secrets; the request asked to keep them and was overridden",
                    groupTransferType);
        }

        applyResetTaskList(groupInfos, groupResetTask);

        // 按资源类型提取资源 ID
        Map<ResourceType, Set<String>> resourceIdsByType = extractResourceIdsByType(groupInfos);

        // 通过资源处理器加载各类资源
        Map<ResourceType, List<?>> resourcesByType = new LinkedHashMap<>();
        for (Map.Entry<ResourceType, Set<String>> entry : resourceIdsByType.entrySet()) {
            ResourceHandler handler = resourceHandlerRegistry.getHandler(entry.getKey());
            if (handler != null) {
                List<?> resources = handler.loadResources(new ArrayList<>(entry.getValue()), user);
                resourcesByType.put(entry.getKey(), resources);
            }
        }

        // 构建导出 payload
        Map<String, List<TaskUpAndLoadDto>> payloadsByType = new LinkedHashMap<>();
        for (Map.Entry<ResourceType, List<?>> entry : resourcesByType.entrySet()) {
            ResourceHandler handler = resourceHandlerRegistry.getHandler(entry.getKey());
            if (handler != null) {
                handler.handleRelatedResources(payloadsByType, entry.getValue(), user,new HashSet<>(), maskSecrets);
            }
        }
        for (Map.Entry<ResourceType, List<?>> entry : resourcesByType.entrySet()) {
            ResourceHandler handler = resourceHandlerRegistry.getHandler(entry.getKey());
            if (handler != null) {
                List<TaskUpAndLoadDto> payload = handler.buildExportPayload(entry.getValue(), user, maskSecrets);
                payloadsByType.put(entry.getKey().name(), payload);
            }
        }
        // 导出连接关联的模型元数据（database 级别 + table/collection 级别，不含任务派生的模型）
        Set<String> exportConnectionIds = new HashSet<>();
        for (Map.Entry<ResourceType, List<?>> entry : resourcesByType.entrySet()) {
            ResourceHandler handler = resourceHandlerRegistry.getHandler(entry.getKey());
            if (handler != null) {
                handler.loadConnections(entry.getValue()).stream()
                        .filter(c -> c.getId() != null)
                        .forEach(c -> exportConnectionIds.add(c.getId().toHexString()));
            }
        }
        if (!exportConnectionIds.isEmpty()) {
            List<TaskUpAndLoadDto> connMetadataPayload = buildConnectionMetadataPayload(exportConnectionIds, user, maskSecrets);
            if (!connMetadataPayload.isEmpty()) {
                payloadsByType.computeIfAbsent(ResourceType.CONNECTION.name(), k -> new ArrayList<>())
                        .addAll(connMetadataPayload);
                log.info("Exported connection metadata, connectionCount={}, metadataCount={}",
                        exportConnectionIds.size(), connMetadataPayload.size());
            }
        }

        // 构建资源 id → name 映射，用于在 GroupInfo 的 resourceItemList 中补充资源名称
        Map<String, String> resourceIdToName = buildResourceIdToNameMap(payloadsByType);
        List<TaskUpAndLoadDto> groupInfoPayload = buildGroupInfoPayload(groupInfos, resourceIdToName);

        // 构建用户/角色/权限导出数据
        Map<String, byte[]> userExportContents = buildUserExportData(groupInfos, user);

        // 构建导出记录
        String yyyymmdd = DateUtil.today().replaceAll("-", "");
        String name = buildGroupExportFileName(groupInfos, yyyymmdd);
        GroupInfoRecordDto recordDto = buildExportRecord(GroupInfoRecordDto.TYPE_EXPORT, user,
                buildExportRecordDetails(groupInfos, resourcesByType), name, exportGroupRequest, groupInfos.get(0));
        if (isMaskForciblyOverridden(exportGroupRequest)) {
            // 用户明确要保真却被强制脱敏 —— 不能静默吞掉这个请求（[ADR-0034] D2）。
            // 成功路径的 updateRecordStatus 传 message=null，不会覆盖这里写的内容。
            recordDto.setMessage(MASK_FORCED_MESSAGE);
        }
        recordDto = groupInfoRecordService.save(recordDto, user);

        // 构建导出文件内容
        Map<String, byte[]> contents = buildExportContents(groupInfoPayload, payloadsByType, userExportContents,
                maskSecrets);

        log.info("Start exporting groups, groupCount={}, user={}", groupInfos.size(), user.getUsername());

		doExport(response, exportGroupRequest, user, contents, name, groupInfos, recordDto);
	}

	private void doExport(HttpServletResponse response, ExportGroupRequest exportGroupRequest, UserDetail user, Map<String, byte[]> contents, String name, List<GroupInfoDto> groupInfos, GroupInfoRecordDto recordDto) {
		GroupTransferType groupTransferType = exportGroupRequest.getGroupTransferType();
		if (groupTransferType.isAsync()) {
			// Execute asynchronously
			GroupInfoService groupInfoService = SpringContextHelper.getBean(GroupInfoService.class);
			groupInfoService.executeExportAsync(response, exportGroupRequest, user, contents, name, groupInfos, recordDto);
		} else {
			// Execute synchronously
			performExport(response, exportGroupRequest, user, contents, name, groupInfos, recordDto, false);
		}
	}

	/**
	 * Execute the actual export process asynchronously.
	 */
	@Async
	public void executeExportAsync(HttpServletResponse response, ExportGroupRequest exportGroupRequest, UserDetail user, Map<String, byte[]> contents, String name, List<GroupInfoDto> groupInfos, GroupInfoRecordDto recordDto) {
		log.info("Async export started, recordId={}, fileName={}", recordDto.getId(), name);
		performExport(response, exportGroupRequest, user, contents, name, groupInfos, recordDto, true);
	}

	/**
	 * Perform the actual export operation.
	 *
	 * @param isAsync Whether this is an async execution (affects logging)
	 */
	private void performExport(HttpServletResponse response, ExportGroupRequest exportGroupRequest, UserDetail user, Map<String, byte[]> contents, String name, List<GroupInfoDto> groupInfos, GroupInfoRecordDto recordDto, boolean isAsync) {
		GroupTransferType groupTransferType = exportGroupRequest.getGroupTransferType();
		try {
			GroupTransferStrategy strategy = transferStrategyRegistry.getStrategy(groupTransferType);
			if (strategy == null) {
				throw new BizException("GroupInfo.TransferStrategy.NotFound");
			}
			strategy.exportGroups(new GroupExportRequest(response, contents, name, groupInfos.get(0),
						exportGroupRequest.getGitTag(),
						exportGroupRequest.getGitBranchName(),
						exportGroupRequest.getGitPrTitle(),
						exportGroupRequest.getGitPrDescription(),
						recordDto));
			updateRecordStatus(recordDto.getId(), GroupInfoRecordDto.STATUS_COMPLETED, null,
					recordDto.getDetails(), user);
			if (groupTransferType.equals(GroupTransferType.GIT)) {
				updateGitOperationStep(recordDto, user);
			}
			if (isAsync) {
				log.info("Async export completed successfully, recordId={}, fileName={}, groupCount={}", recordDto.getId(), name, groupInfos.size());
			} else {
				log.info("Group export completed successfully, groupCount={}, fileName={}", groupInfos.size(), name);
			}
		} catch (Exception e) {
			updateRecordStatus(recordDto.getId(), GroupInfoRecordDto.STATUS_FAILED, e.getMessage(),
					recordDto.getDetails(), user);
			if (groupTransferType.equals(GroupTransferType.GIT)) {
				updateGitOperationStep(recordDto, user);
			}
			if (isAsync) {
				log.error("Async export failed, recordId={}, fileName={}, groupCount={}, error={}", recordDto.getId(), name, groupInfos.size(),
						ThrowableUtils.getStackTraceByPn(e));
			} else {
				log.error("Group export failed, groupCount={}, error={}", groupInfos.size(),
						ThrowableUtils.getStackTraceByPn(e));
				if (e instanceof BizException) {
					throw (BizException) e;
				}
				throw new BizException("Group.Export.Error", e.getMessage());
			}
		}
	}

	/**
     * Batch import groups asynchronously.
     * Returns the record ID immediately, and the import is executed in the
     * background.
     *
     * @param resource   The tar file to import
     * @param user       User details
     * @param importMode Import mode
     * @return Record ID for tracking import progress
     */
    public ObjectId batchImportGroup(Object resource, UserDetail user, ImportModeEnum importMode)
            throws IOException {
        GroupTransferStrategy strategy = transferStrategyRegistry.getStrategy(GroupTransferType.FILE);;
        if (strategy == null) {
            throw new BizException("GroupInfo.TransferStrategy.NotFound");
        }
        return strategy.importGroups(new GroupImportRequest(resource, user, importMode));
    }

    public ObjectId batchImportGroupInternal(Map<String, List<TaskUpAndLoadDto>> payloads, UserDetail user, ImportModeEnum importMode,String name){
        if (importMode == null) {
            importMode = ImportModeEnum.GROUP_IMPORT;
        }
        // Create import record with initial progress
        GroupInfoRecordDto recordDto = buildRecord(GroupInfoRecordDto.TYPE_IMPORT, user, new ArrayList<>(), name);
        recordDto.setProgress(0);
        recordDto = groupInfoRecordService.save(recordDto, user);

        ObjectId recordId = recordDto.getId();

        // Execute import asynchronously
        GroupInfoService groupInfoService = SpringContextHelper.getBean(GroupInfoService.class);
        groupInfoService.executeImportAsync(payloads, user, importMode, name, recordId);
        return recordId;
    }

    // ====================== Preview (compare) APIs ======================

    public GroupPreviewResult previewImport(MultipartFile file, UserDetail user) throws IOException {
        Map<String, List<TaskUpAndLoadDto>> payloads = parseImportPayloads(file);
        GroupPreviewResult result = new GroupPreviewResult();
        result.setConnections(buildConnectionDiff(payloads, user));
        result.setTasks(buildTaskDiff(payloads, user));
        result.setApis(buildApiDiff(payloads, user));
        return result;
    }

    public ResourceDiff previewConnections(MultipartFile file, UserDetail user) throws IOException {
        return buildConnectionDiff(parseImportPayloads(file), user);
    }

    public ResourceDiff previewTasks(MultipartFile file, UserDetail user) throws IOException {
        return buildTaskDiff(parseImportPayloads(file), user);
    }

    public ResourceDiff previewMigrateTasks(MultipartFile file, UserDetail user) throws IOException {
        return buildTaskDiff(filterPayloadsByTaskType(parseImportPayloads(file), "MigrateTask.json"), user);
    }

    public ResourceDiff previewSyncTasks(MultipartFile file, UserDetail user) throws IOException {
        return buildTaskDiff(filterPayloadsByTaskType(parseImportPayloads(file), "SyncTask.json"), user);
    }

    public ResourceDiff previewApis(MultipartFile file, UserDetail user) throws IOException {
        return buildApiDiff(parseImportPayloads(file), user);
    }

    // ====================== Split Import APIs (async) ======================

    public GroupImportResult importConnections(MultipartFile file, ImportModeEnum importMode,
            UserDetail user, MultipartFile vaultFile, boolean sync) throws IOException {
        Map<String, List<TaskUpAndLoadDto>> payloads = parseImportPayloads(file);
        ResourceDiff diff = buildConnectionDiff(payloads, user);
        String fileName = file.getOriginalFilename();
        // 优先使用单独上传的 vault 文件；若未传，则尝试从 tar 包内的 vault.json 读取
        Map<String, String> vaultSecrets = parseVaultFile(vaultFile);
        if (vaultSecrets.isEmpty()) {
            vaultSecrets = parseVaultSecrets(payloads);
        }
        GroupInfoRecordDto recordDto = buildRecord(GroupInfoRecordDto.TYPE_IMPORT, user, new ArrayList<>(), fileName);
        recordDto.setProgress(0);
        recordDto = groupInfoRecordService.save(recordDto, user);
        ObjectId recordId = recordDto.getId();
        ImportModeEnum effectiveMode = importMode != null ? importMode : ImportModeEnum.GROUP_IMPORT;
        if (sync) {
            // 直接调用，绕过 Spring AOP 代理，@Async 不生效，同步执行
            executeImportConnectionsAsync(payloads, effectiveMode, user, recordId, vaultSecrets);
        } else {
            GroupInfoService self = SpringContextHelper.getBean(GroupInfoService.class);
            self.executeImportConnectionsAsync(payloads, effectiveMode, user, recordId, vaultSecrets);
        }
        return new GroupImportResult(recordId.toHexString(), diff);
    }


    public GroupImportResult importTasks(MultipartFile file, ImportModeEnum importMode, UserDetail user,
            boolean sync) throws IOException {
        return doImportTasks(parseImportPayloads(file), file.getOriginalFilename(), importMode, user, sync);
    }

    public GroupImportResult importMigrateTasks(MultipartFile file, ImportModeEnum importMode, UserDetail user,
            boolean sync) throws IOException {
        return doImportTasks(filterPayloadsByTaskType(parseImportPayloads(file), "MigrateTask.json"),
                file.getOriginalFilename(), importMode, user, sync);
    }

    public GroupImportResult importSyncTasks(MultipartFile file, ImportModeEnum importMode, UserDetail user,
            boolean sync) throws IOException {
        return doImportTasks(filterPayloadsByTaskType(parseImportPayloads(file), "SyncTask.json"),
                file.getOriginalFilename(), importMode, user, sync);
    }

    private GroupImportResult doImportTasks(Map<String, List<TaskUpAndLoadDto>> payloads,
            String fileName, ImportModeEnum importMode, UserDetail user, boolean sync) {
        ResourceDiff diff = buildTaskDiff(payloads, user);
        GroupInfoRecordDto recordDto = buildRecord(GroupInfoRecordDto.TYPE_IMPORT, user, new ArrayList<>(), fileName);
        recordDto.setProgress(0);
        recordDto = groupInfoRecordService.save(recordDto, user);
        ObjectId recordId = recordDto.getId();
        ImportModeEnum effectiveMode = importMode != null ? importMode : ImportModeEnum.GROUP_IMPORT;
        if (sync) {
            executeImportTasksStandaloneAsync(payloads, effectiveMode, user, recordId);
        } else {
            GroupInfoService self = SpringContextHelper.getBean(GroupInfoService.class);
            self.executeImportTasksStandaloneAsync(payloads, effectiveMode, user, recordId);
        }
        return new GroupImportResult(recordId.toHexString(), diff);
    }

    public ObjectId importApisByNames(MultipartFile file, List<String> names,
            ImportModeEnum importMode, UserDetail user) throws IOException {
        Map<String, List<TaskUpAndLoadDto>> payloads = parseImportPayloads(file);
        String fileName = file.getOriginalFilename();
        GroupInfoRecordDto recordDto = buildRecord(GroupInfoRecordDto.TYPE_IMPORT, user, new ArrayList<>(), fileName);
        recordDto.setProgress(0);
        recordDto = groupInfoRecordService.save(recordDto, user);
        ObjectId recordId = recordDto.getId();
        GroupInfoService self = SpringContextHelper.getBean(GroupInfoService.class);
        self.executeImportApisAsync(payloads, names, importMode != null ? importMode : ImportModeEnum.GROUP_IMPORT, user, recordId);
        return recordId;
    }

    public GroupImportResult importApis(MultipartFile file, ImportModeEnum importMode, UserDetail user,
            boolean sync) throws IOException {
        Map<String, List<TaskUpAndLoadDto>> payloads = parseImportPayloads(file);
        ResourceDiff diff = buildApiDiff(payloads, user);
        String fileName = file.getOriginalFilename();
        GroupInfoRecordDto recordDto = buildRecord(GroupInfoRecordDto.TYPE_IMPORT, user, new ArrayList<>(), fileName);
        recordDto.setProgress(0);
        recordDto = groupInfoRecordService.save(recordDto, user);
        ObjectId recordId = recordDto.getId();
        ImportModeEnum effectiveMode = importMode != null ? importMode : ImportModeEnum.REPLACE;
        if (sync) {
            executeImportApisStandaloneAsync(payloads, effectiveMode, user, recordId);
        } else {
            GroupInfoService self = SpringContextHelper.getBean(GroupInfoService.class);
            self.executeImportApisStandaloneAsync(payloads, effectiveMode, user, recordId);
        }
        return new GroupImportResult(recordId.toHexString(), diff);
    }

    // ====================== Serving index leg (TAP-12057 · P4-1) ======================
    //
    // 索引腿在部署矩阵里排在 apis 之后、独立成腿（方案 §3.5）：建索引是整条流水线里唯一昂贵且在
    // 已有数据的集合上带风险的操作，必须在计划表里显式可见、可单独审阅。
    //
    // 与 apis 腿的两点差别是刻意的：
    //   1. **不看 Module diff**。apis 腿只对有变更的 Module 落地（见 executeImportApisStandaloneAsync
    //      里的 toImport 过滤），于是「API 一个字没改、但目标库索引被人删了」永远补不回来。
    //      索引腿的输入是包里的声明 + conMap，与 Module 有没有 diff 无关。
    //   2. **不写 Module**。声明落库归 apis 腿；这一腿只把索引建到用户库（ADR-0002 两库红线）。

    public ServingIndexPreviewResult previewIndexes(MultipartFile file, UserDetail user) throws IOException {
        return previewIndexes(parseImportPayloads(file), user);
    }

    ServingIndexPreviewResult previewIndexes(Map<String, List<TaskUpAndLoadDto>> payloads, UserDetail user) {
        Map<ResourceType, Map<String, ?>> resourceMapsByType = new LinkedHashMap<>();
        Map<ResourceType, List<MetadataInstancesDto>> metadataByType = new LinkedHashMap<>();
        List<ModulesDto> modules = collectPackagedModules(payloads, resourceMapsByType, metadataByType);
        if (modules.isEmpty()) {
            log.info("serving index preview: package carries no API, nothing to plan");
            return ServingIndexPlanDiffs.preview(new ServingIndexLandingReport());
        }
        Map<String, DataSourceConnectionDto> conMap =
                buildConMapFromPayload(payloads, resourceMapsByType, metadataByType, user);

        // 首次部署到全新环境时，连接由排在索引腿之后的 connections 腿建立，此刻还查不到（ADR-0032）：
        // 「包里带了、目标环境暂无」是正常中间态，不能与「包里根本没带」一样报红——那会让整条流水线
        // 在部署任何东西之前自锁。前者按包内声明出乐观计划（读不到目标库，无从知道哪些已存在；落地时
        // 会前置 QueryIndexes 自写比对并跳过），后者仍交给 dry-run 照常报 CONNECTION_UNRESOLVED。
        ServingIndexPendingPlans.Split split = ServingIndexPendingPlans.split(
                modules, conMap, packagedConnections(resourceMapsByType));
        log.info("serving index preview: apis = {}, conMap = {}, dry-run = {}, planned-by-declaration = {}",
                modules.size(), conMap.size(), split.getResolved().size(), split.getPendingRows().size());

        ServingIndexLandingReport report = split.getResolved().isEmpty()
                ? new ServingIndexLandingReport()
                : servingIndexLandingService.preview(split.getResolved(), conMap, user);
        ServingIndexPreviewResult result = ServingIndexPlanDiffs.preview(report, databaseTypesByTargetId(conMap));
        result.getAdd().addAll(split.getPendingRows());
        result.getCommands().addAll(split.getPendingCommands());
        return result;
    }

    /**
     * {@code 目标连接 id → database_type}——给计划表配手工执行语句用（只有 MongoDB 出语句）。
     *
     * <p>键取<b>目标</b>连接的 id：报告里 target 的 connectionId 是解析之后的那个，
     * 与 conMap 的键（导出侧 id）不是一回事。</p>
     */
    private Map<String, String> databaseTypesByTargetId(Map<String, DataSourceConnectionDto> conMap) {
        Map<String, String> types = new LinkedHashMap<>();
        for (DataSourceConnectionDto connection : conMap.values()) {
            if (connection != null && connection.getId() != null) {
                types.put(connection.getId().toHexString(), connection.getDatabase_type());
            }
        }
        return types;
    }

    /** 包里带来的连接（{@code 导出侧 id → 连接}）——用来分辨「待落地」与「包里根本没带」。 */
    @SuppressWarnings("unchecked")
    private Map<String, DataSourceConnectionDto> packagedConnections(
            Map<ResourceType, Map<String, ?>> resourceMapsByType) {
        return (Map<String, DataSourceConnectionDto>) resourceMapsByType
                .getOrDefault(ResourceType.CONNECTION, Collections.emptyMap());
    }

    public ServingIndexImportResult importIndexes(MultipartFile file, UserDetail user) throws IOException {
        return importIndexes(parseImportPayloads(file), user);
    }

    ServingIndexImportResult importIndexes(Map<String, List<TaskUpAndLoadDto>> payloads, UserDetail user) {
        Map<ResourceType, Map<String, ?>> resourceMapsByType = new LinkedHashMap<>();
        Map<ResourceType, List<MetadataInstancesDto>> metadataByType = new LinkedHashMap<>();
        List<ModulesDto> modules = collectPackagedModules(payloads, resourceMapsByType, metadataByType);
        if (modules.isEmpty()) {
            log.info("serving index import: package carries no API, nothing to land");
            return ServingIndexPlanDiffs.imported(new ServingIndexLandingWorkList());
        }
        Map<String, DataSourceConnectionDto> conMap =
                buildConMapFromPayload(payloads, resourceMapsByType, metadataByType, user);
        log.info("serving index import: apis = {}, conMap = {}", modules.size(), conMap.size());
        return ServingIndexPlanDiffs.imported(servingIndexLandingService.landAfterImport(modules, conMap, user));
    }

    /** 解析出包里的 Module（声明就在它们身上），同时把 resourceMap/metadata 填给调用方后续复用。 */
    @SuppressWarnings("unchecked")
    private List<ModulesDto> collectPackagedModules(Map<String, List<TaskUpAndLoadDto>> payloads,
            Map<ResourceType, Map<String, ?>> resourceMapsByType,
            Map<ResourceType, List<MetadataInstancesDto>> metadataByType) {
        ResourceHandler moduleHandler = resourceHandlerRegistry.getHandler(ResourceType.MODULE);
        if (moduleHandler != null) {
            String filename = ResourceType.getResourceName(ResourceType.MODULE.name());
            List<TaskUpAndLoadDto> payload = payloads.getOrDefault(filename, Collections.emptyList());
            Map<String, Object> resourceMap = new LinkedHashMap<>();
            List<MetadataInstancesDto> metadata = new ArrayList<>();
            moduleHandler.collectPayload(payload, resourceMap, metadata);
            resourceMapsByType.put(ResourceType.MODULE, resourceMap);
            metadataByType.put(ResourceType.MODULE, metadata);
        }
        Map<String, ModulesDto> modules = (Map<String, ModulesDto>) resourceMapsByType
                .getOrDefault(ResourceType.MODULE, Collections.emptyMap());
        return new ArrayList<>(modules.values());
    }

    /**
     * 建立 {@code 导出侧连接 id → 目标环境连接} 的 conMap（<b>按 id 匹配，不按连接名</b>——
     * 同名连接互相覆盖是既有教训，见 {@code DataSourceServiceImpl.batchImport} 的注释）。
     *
     * <p>apis 腿与索引腿<b>共用这一份</b>：两条腿若各解析各的，同一个包在同一环境里可能落到不同的库，
     * 而「索引建到别人的库」不报错、只表现为全表扫描（<b>ADR-0002</b> 两库红线）。</p>
     */
    @SuppressWarnings("unchecked")
    private Map<String, DataSourceConnectionDto> buildConMapFromPayload(Map<String, List<TaskUpAndLoadDto>> payloads,
            Map<ResourceType, Map<String, ?>> resourceMapsByType,
            Map<ResourceType, List<MetadataInstancesDto>> metadataByType, UserDetail user) {
        // CONNECTION 没有专用 handler，通过任意已注册 handler 的 collectPayloadRelatedResources 解析连接数据
        resourceHandlerRegistry.getAllHandlers().stream().findFirst().ifPresent(
                h -> h.collectPayloadRelatedResources(payloads, resourceMapsByType, metadataByType, user));

        // 用 payload 中连接的 _id 查询 DB 里已存在的连接，建立 旧ID -> 连接DTO 的映射
        Map<String, DataSourceConnectionDto> conMap = new HashMap<>();
        Map<String, DataSourceConnectionDto> payloadConnections = (Map<String, DataSourceConnectionDto>) resourceMapsByType
                .getOrDefault(ResourceType.CONNECTION, Collections.emptyMap());
        if (payloadConnections.isEmpty()) {
            return conMap;
        }
        List<ObjectId> connectionIds = payloadConnections.keySet().stream()
                .filter(StringUtils::isNotBlank)
                .map(ObjectId::new)
                .collect(Collectors.toList());
        Map<String, DataSourceConnectionDto> existingById = connectionIds.isEmpty()
                ? Collections.emptyMap()
                : dataSourceService.findAllDto(
                        new Query(Criteria.where("_id").in(connectionIds).and("is_deleted").ne(true)), user)
                    .stream().collect(Collectors.toMap(c -> c.getId().toHexString(), c -> c, (a, b) -> a));
        for (String oldId : payloadConnections.keySet()) {
            DataSourceConnectionDto existing = existingById.get(oldId);
            if (existing != null) {
                conMap.put(oldId, existing);
                log.info("conMap built (api): id={}, name={}", oldId, existing.getName());
            } else {
                log.warn("conMap build (api): connection id={} not found in DB", oldId);
            }
        }
        log.info("conMap built from payload connections (api), payload size={}, matched={}",
                payloadConnections.size(), conMap.size());
        return conMap;
    }

    /**
     * 同步导入 GroupInfo：从文件（tar 或 json）中解析 GroupInfo.json，
     * 按资源类型+名称在 DB 中查找当前资源 ID，然后以 name 为 key upsert 各分组。
     */
    public ObjectId importGroupInfo(MultipartFile file, ImportModeEnum importMode, UserDetail user) throws IOException {
        Map<String, List<TaskUpAndLoadDto>> payloads = parseImportPayloads(file);
        String fileName = file.getOriginalFilename();

        List<TaskUpAndLoadDto> groupPayload = payloads.getOrDefault("GroupInfo.json", Collections.emptyList());
        List<GroupInfoDto> groupInfos = new ArrayList<>();
        collectGroupInfoPayload(groupPayload, groupInfos);

        if (CollectionUtils.isEmpty(groupInfos)) {
            throw new BizException("GroupInfo.Not.Found");
        }

        GroupInfoRecordDto recordDto = buildRecord(GroupInfoRecordDto.TYPE_IMPORT, user, new ArrayList<>(), fileName);
        recordDto.setProgress(0);
        recordDto = groupInfoRecordService.save(recordDto, user);
        ObjectId recordId = recordDto.getId();

        try {
            for (GroupInfoDto groupInfo : groupInfos) {
                String originalUserId = groupInfo.getUserId();
                groupInfo.setCreateUser(null);
                groupInfo.setCustomId(null);
                groupInfo.setLastUpdBy(null);
                if (groupInfo.getId() == null) {
                    if (StringUtils.isBlank(groupInfo.getName())) {
                        log.warn("GroupInfo has no _id and no name, skip import");
                        continue;
                    }
                    log.info("GroupInfo has no _id, upsert by name: {}", groupInfo.getName());
                    groupInfo.setId(new ObjectId());
                    upsertByWhere(Where.where("name", groupInfo.getName()), groupInfo, user);
                } else {
                    upsertByWhere(Where.where("_id", groupInfo.getId().toHexString()), groupInfo, user);
                }
                // upsertByWhere 底层 applyUserDetail 会用当前登录用户覆盖 user_id，需要还原为导出文件中的原始值
                if (StringUtils.isNotBlank(originalUserId)) {
                    update(Query.query(Criteria.where("_id").is(groupInfo.getId())),
                            new Update().set("user_id", originalUserId));
                }
            }
            updateRecordStatus(recordId, GroupInfoRecordDto.STATUS_COMPLETED, null, new ArrayList<>(), user);
        } catch (Exception e) {
            updateRecordStatus(recordId, GroupInfoRecordDto.STATUS_FAILED, ExceptionUtils.getMessage(e), new ArrayList<>(), user);
            throw e;
        }
        return recordId;
    }

    /**
     * 根据资源类型+名称在 DB 中查找当前资源 ID，返回解析后的 ResourceItem 列表。
     * 若 name 字段为空则保留原 id 不变。
     */
    private List<ResourceItem> resolveResourceItemIds(List<ResourceItem> items, UserDetail user) {
        if (CollectionUtils.isEmpty(items)) {
            return new ArrayList<>();
        }

        // 直接使用 ResourceItem 中的 _id，不再按 name 查找
        List<ResourceItem> resolved = new ArrayList<>();
        for (ResourceItem item : items) {
            if (item == null || item.getType() == null) continue;
            if (StringUtils.isBlank(item.getId())) {
                log.warn("ResourceItem has no id, skip: name={}, type={}", item.getName(), item.getType());
                continue;
            }
            ResourceItem copy = new ResourceItem();
            copy.setType(item.getType());
            copy.setId(item.getId());
            resolved.add(copy);
        }
        return resolved;
    }

    @Async
    public void executeImportConnectionsAsync(Map<String, List<TaskUpAndLoadDto>> payloads,
            ImportModeEnum importMode, UserDetail user, ObjectId recordId, Map<String, String> vaultSecrets) {
        log.info("Async import connections started, recordId={}", recordId);
        try {
            // 参照 buildConnectionDiff：以 name 为 key，用 parseConnectionDto 解析（带异常保护）
            Map<String, DataSourceConnectionDto> connections = new LinkedHashMap<>();
            List<MetadataInstancesDto> connectionMetadata = new ArrayList<>();
            for (TaskUpAndLoadDto item : payloads.getOrDefault("Connection.json", Collections.emptyList())) {
                if (GroupConstants.COLLECTION_CONNECTION.equals(item.getCollectionName())) {
                    DataSourceConnectionDto conn = parseConnectionDto(item.getJson());
                    if (conn != null && conn.getId() != null) {
                        connections.putIfAbsent(conn.getId().toHexString(), conn);
                    } else if (conn != null) {
                        log.warn("Connection has no _id, skip: name={}", conn.getName());
                    }
                } else if (GroupConstants.COLLECTION_METADATA_INSTANCES.equals(item.getCollectionName())) {
                    MetadataInstancesDto metadata = JsonUtil.parseJsonUseJackson(item.getJson(), MetadataInstancesDto.class);
                    if (metadata != null) {
                        connectionMetadata.add(metadata);
                    }
                }
            }
            // 参照 executeImportAsync Stage 1：校验、vault 注入、batchImport
            try {
                batchUpChecker.checkDataSourceConnection(new ArrayList<>(connections.values()), user, false);
            } catch (Exception e) {
                updateRecordStatus(recordId, GroupInfoRecordDto.STATUS_FAILED, ExceptionUtils.getMessage(e), null, user);
                throw new RuntimeException(e);
            }
            // 导入 MetadataDefinition（标签），并更新 connections 的 listtags ID 映射
            Map<String, String> tagMap = importMetadataDefinitionsAndGetTagMap(payloads, user);
            if (!tagMap.isEmpty()) {
                Map<ResourceType, Map<String, ?>> connResourceMap = new LinkedHashMap<>();
                connResourceMap.put(ResourceType.CONNECTION, connections);
                checkTags(connResourceMap, tagMap);
            }
            if (!vaultSecrets.isEmpty()) {
                log.info("Vault secrets found, injecting into {} connections", connections.size());
                injectVaultSecrets(connections, vaultSecrets, user);
            }
            // 在 vault 注入之后、落库之前：包里仍缺的敏感字段改用目标既有值，绝不写空
            // （[ADR-0034] D5）。刻意放在 vaultSecrets 判空之外——最危险的正是「没带 vault」。
            // 这条路的 details 本来是空的，保留清单就是它唯一的内容（D7 不许只落日志）。
            List<GroupInfoRecordDetail> details = new ArrayList<>();
            Map<String, String> keptDatabaseAndSchema = new LinkedHashMap<>();
            reportPreservedSecrets(details,
                    preserveExistingSecrets(payloads, connections, user, vaultSecrets, keptDatabaseAndSchema),
                    connections);
            reportKeptDatabaseAndSchema(details, keptDatabaseAndSchema, connections);
            refreshImportLastUpdate(connections.values(), connectionMetadata);
            Map<String, DataSourceConnectionDto> conMap = dataSourceService.batchImport(
                    new ArrayList<>(connections.values()), user, importMode);
            metadataInstancesService.batchImport(connectionMetadata, user, conMap, new HashMap<>(), new HashMap<>());
            log.info("Async import connections completed, recordId={}, count={}", recordId, connections.size());
            updateRecordStatus(recordId, GroupInfoRecordDto.STATUS_COMPLETED, null, details, user);
        } catch (Exception e) {
            log.error("Async import connections failed, recordId={}, error={}",
                    recordId, ThrowableUtils.getStackTraceByPn(e));
            updateRecordStatus(recordId, GroupInfoRecordDto.STATUS_FAILED, ExceptionUtils.getStackTrace(e), new ArrayList<>(), user);
            // 同步调用时（this 直接调用，绕过 @Async 代理）异常会传播给 HTTP 调用方；
            // 异步调用时（经由 Spring proxy）异常由 AsyncUncaughtExceptionHandler 静默处理。
            throw new BizException("Group.Import.Failed", e.getMessage());
        }
    }

    @Async
    public void executeImportTasksAsync(Map<String, List<TaskUpAndLoadDto>> payloads, List<String> names,
            ImportModeEnum importMode, UserDetail user, ObjectId recordId) {
        log.info("Async import tasks started, recordId={}", recordId);
        try {
            Map<ResourceType, Map<String, ?>> resourceMapsByType = new LinkedHashMap<>();
            Map<ResourceType, List<MetadataInstancesDto>> metadataByType = new LinkedHashMap<>();
            // collect tasks via handlers
            for (ResourceType type : List.of(ResourceType.MIGRATE_TASK, ResourceType.SYNC_TASK, ResourceType.INSPECT_TASK)) {
                ResourceHandler handler = resourceHandlerRegistry.getHandler(type);
                if (handler != null) {
                    String filename = ResourceType.getResourceName(type.name());
                    List<TaskUpAndLoadDto> payload = payloads.getOrDefault(filename, Collections.emptyList());
                    Map<String, Object> resourceMap = new LinkedHashMap<>();
                    List<MetadataInstancesDto> metadata = new ArrayList<>();
                    handler.collectPayload(payload, resourceMap, metadata);
                    resourceMapsByType.put(type, resourceMap);
                    metadataByType.put(type, metadata);
                    handler.collectPayloadRelatedResources(payloads, resourceMapsByType, metadataByType, user);
                }
            }
            Map<String, TaskDto> migrateTasks = (Map<String, TaskDto>) resourceMapsByType.getOrDefault(ResourceType.MIGRATE_TASK, Collections.emptyMap());
            Map<String, TaskDto> syncTasks = (Map<String, TaskDto>) resourceMapsByType.getOrDefault(ResourceType.SYNC_TASK, Collections.emptyMap());
            Map<String, TaskDto> shareCacheTasks = (Map<String, TaskDto>) resourceMapsByType.getOrDefault(ResourceType.SHARE_CACHE, Collections.emptyMap());
            Map<String, InspectDto> inspectTasks = (Map<String, InspectDto>) resourceMapsByType.getOrDefault(ResourceType.INSPECT_TASK, Collections.emptyMap());
            // filter by names
            if (CollectionUtils.isNotEmpty(names)) {
                migrateTasks.entrySet().removeIf(e -> !names.contains(e.getValue().getName()));
                syncTasks.entrySet().removeIf(e -> !names.contains(e.getValue().getName()));
                shareCacheTasks.entrySet().removeIf(e -> !names.contains(e.getValue().getName()));
                inspectTasks.entrySet().removeIf(e -> !names.contains(e.getValue().getName()));
            }
            List<TaskDto> allTasks = new ArrayList<>();
            allTasks.addAll(migrateTasks.values());
            allTasks.addAll(syncTasks.values());
            allTasks.addAll(shareCacheTasks.values());
            // Build conMap from existing DB connections
            Map<String, DataSourceConnectionDto> conMap = new HashMap<>();
            Map<String, String> taskIdMap = new HashMap<>();
            Map<String, String> nodeIdMap = new HashMap<>();
            if (CollectionUtils.isNotEmpty(allTasks)) {
                refreshBaseDtoLastUpdate(allTasks);
                taskService.batchImport(allTasks, user, importMode, new ArrayList<>(), conMap, taskIdMap, nodeIdMap, new ArrayList<>());
                List<MetadataInstancesDto> allTaskMetadata = new ArrayList<>();
                allTaskMetadata.addAll(metadataByType.getOrDefault(ResourceType.MIGRATE_TASK, Collections.emptyList()));
                allTaskMetadata.addAll(metadataByType.getOrDefault(ResourceType.SYNC_TASK, Collections.emptyList()));
                allTaskMetadata.addAll(metadataByType.getOrDefault(ResourceType.SHARE_CACHE, Collections.emptyList()));
                refreshMetadataLastUpdate(allTaskMetadata);
                metadataInstancesService.batchImport(allTaskMetadata, user, conMap, taskIdMap, nodeIdMap);
            }
            if (MapUtils.isNotEmpty(inspectTasks)) {
                refreshBaseDtoLastUpdate(inspectTasks.values());
                Map<String, String> taskIdToNameMap = buildTaskIdToNameMap(migrateTasks, syncTasks);
                inspectService.importTaskByGroup(new ArrayList<>(inspectTasks.values()), taskIdMap, taskIdToNameMap, conMap, user);
            }
            log.info("Async import tasks completed, recordId={}, taskCount={}, inspectCount={}", recordId, allTasks.size(), inspectTasks.size());
            updateRecordStatus(recordId, GroupInfoRecordDto.STATUS_COMPLETED, null, new ArrayList<>(), user);
        } catch (Exception e) {
            log.error("Async import tasks failed, recordId={}", recordId, e);
            updateRecordStatus(recordId, GroupInfoRecordDto.STATUS_FAILED, ExceptionUtils.getMessage(e), new ArrayList<>(), user);
        }
    }

    @Async
    public void executeImportApisAsync(Map<String, List<TaskUpAndLoadDto>> payloads, List<String> names,
            ImportModeEnum importMode, UserDetail user, ObjectId recordId) {
        log.info("Async import apis started, recordId={}", recordId);
        try {
            Map<ResourceType, Map<String, ?>> resourceMapsByType = new LinkedHashMap<>();
            Map<ResourceType, List<MetadataInstancesDto>> metadataByType = new LinkedHashMap<>();
            ResourceHandler moduleHandler = resourceHandlerRegistry.getHandler(ResourceType.MODULE);
            if (moduleHandler != null) {
                String filename = ResourceType.getResourceName(ResourceType.MODULE.name());
                List<TaskUpAndLoadDto> payload = payloads.getOrDefault(filename, Collections.emptyList());
                Map<String, Object> resourceMap = new LinkedHashMap<>();
                List<MetadataInstancesDto> metadata = new ArrayList<>();
                moduleHandler.collectPayload(payload, resourceMap, metadata);
                resourceMapsByType.put(ResourceType.MODULE, resourceMap);
                metadataByType.put(ResourceType.MODULE, metadata);
                moduleHandler.collectPayloadRelatedResources(payloads, resourceMapsByType, metadataByType, user);
            }
            Map<String, ModulesDto> modules = (Map<String, ModulesDto>) resourceMapsByType.getOrDefault(ResourceType.MODULE, Collections.emptyMap());
            if (CollectionUtils.isNotEmpty(names)) {
                modules.entrySet().removeIf(e -> !names.contains(e.getValue().getName()));
            }
            if (MapUtils.isNotEmpty(modules)) {
                refreshModuleLastUpdate(modules.values());
                modulesService.batchImport(new ArrayList<>(modules.values()), user, importMode, new HashMap<>(), null);
                refreshMetadataLastUpdate(metadataByType.getOrDefault(ResourceType.MODULE, Collections.emptyList()));
                metadataInstancesService.batchImport(
                        metadataByType.getOrDefault(ResourceType.MODULE, Collections.emptyList()),
                        user, new HashMap<>(), null, null);
            }
            log.info("Async import apis completed, recordId={}, count={}", recordId, modules.size());
            updateRecordStatus(recordId, GroupInfoRecordDto.STATUS_COMPLETED, null, new ArrayList<>(), user);
        } catch (Exception e) {
            log.error("Async import apis failed, recordId={}", recordId, e);
            updateRecordStatus(recordId, GroupInfoRecordDto.STATUS_FAILED, ExceptionUtils.getMessage(e), new ArrayList<>(), user);
        }
    }

    @Async
    public void executeImportApisStandaloneAsync(Map<String, List<TaskUpAndLoadDto>> payloads,
            ImportModeEnum importMode, UserDetail user, ObjectId recordId) {
        log.info("Async import apis started, recordId={}", recordId);
        try {
            // 收集文件中所有 modules
            Map<ResourceType, Map<String, ?>> resourceMapsByType = new LinkedHashMap<>();
            Map<ResourceType, List<MetadataInstancesDto>> metadataByType = new LinkedHashMap<>();
            List<ModulesDto> allModules = collectPackagedModules(payloads, resourceMapsByType, metadataByType);
            if (allModules.isEmpty()) {
                log.info("Async import apis completed, no modules found, recordId={}", recordId);
                updateRecordStatus(recordId, GroupInfoRecordDto.STATUS_COMPLETED, null, new ArrayList<>(), user);
                return;
            }

            // 导入 API 分组（MetadataDefinition），同时更新 modules 的 listtags ID 映射
            Map<String, String> tagMap = importMetadataDefinitionsAndGetTagMap(payloads, user);
            checkTags(resourceMapsByType, tagMap);

            // 通过 diff 确定哪些 API 有变更（新增 + 有内容变化），只对这些进行导入
            ResourceDiff diff = buildApiDiff(payloads, user);
            Set<String> changedNames = new HashSet<>();
            diff.getAdd().forEach(item -> changedNames.add(item.getName()));
            diff.getUpdate().forEach(item -> changedNames.add(item.getName()));
            log.info("Async import apis: add={}, update={}, total changed={}, recordId={}",
                    diff.getAdd().size(), diff.getUpdate().size(), changedNames.size(), recordId);

            Map<String, DataSourceConnectionDto> conMap =
                    buildConMapFromPayload(payloads, resourceMapsByType, metadataByType, user);

            // 只导入有变更的 modules
            List<ModulesDto> toImport = allModules.stream()
                    .filter(m -> changedNames.contains(m.getName()))
                    .collect(Collectors.toList());

            if (CollectionUtils.isNotEmpty(toImport)) {
                // handleReplaceMode 内部处理：若已有 API 状态为 active → 先 unpublish → 覆盖内容 → republish
                refreshModuleLastUpdate(toImport);
                modulesService.batchImport(toImport, user, importMode, conMap, null);
                refreshMetadataLastUpdate(metadataByType.getOrDefault(ResourceType.MODULE, Collections.emptyList()));
                metadataInstancesService.batchImport(
                        metadataByType.getOrDefault(ResourceType.MODULE, Collections.emptyList()),
                        user, conMap, null, null);
                // TAP-12057：这条腿**不建索引**。索引在部署矩阵里是排在 apis 之后的独立一腿
                // （/import/indexes，ADR-0030），由它在自己的审批闸后建。P3-1 当初把落地接在这里，
                // 是因为那时还没有独立腿；两条路并存的后果是本腿异步抢先建掉，审批人被叫住时索引
                // 早已存在，而且由哪条腿建取决于时序（2026-08-04 P4-4 实测撞出）。
                // 整包导入腿 executeImportAsync 保留落地——那条流程没有独立索引腿。
            }

            log.info("Async import apis completed, recordId={}, imported={}", recordId, toImport.size());
            updateRecordStatus(recordId, GroupInfoRecordDto.STATUS_COMPLETED, null, new ArrayList<>(), user);
        } catch (Exception e) {
            log.error("Async import apis failed, recordId={}", recordId, e);
            updateRecordStatus(recordId, GroupInfoRecordDto.STATUS_FAILED, ExceptionUtils.getMessage(e), new ArrayList<>(), user);
            throw new BizException("Group.Import.Failed", e.getMessage());
        }
    }

    @Async
    public void executeImportTasksStandaloneAsync(Map<String, List<TaskUpAndLoadDto>> payloads,
            ImportModeEnum importMode, UserDetail user, ObjectId recordId) {
        log.info("Async import tasks standalone started, recordId={}", recordId);
        try {
            // 收集文件中所有 tasks
            Map<ResourceType, Map<String, ?>> resourceMapsByType = new LinkedHashMap<>();
            Map<ResourceType, List<MetadataInstancesDto>> metadataByType = new LinkedHashMap<>();
            for (ResourceType type : List.of(ResourceType.MIGRATE_TASK, ResourceType.SYNC_TASK, ResourceType.INSPECT_TASK)) {
                ResourceHandler handler = resourceHandlerRegistry.getHandler(type);
                if (handler != null) {
                    String filename = ResourceType.getResourceName(type.name());
                    List<TaskUpAndLoadDto> payload = payloads.getOrDefault(filename, Collections.emptyList());
                    Map<String, Object> resourceMap = new LinkedHashMap<>();
                    List<MetadataInstancesDto> metadata = new ArrayList<>();
                    handler.collectPayload(payload, resourceMap, metadata);
                    resourceMapsByType.put(type, resourceMap);
                    metadataByType.put(type, metadata);
                }
            }
            // CONNECTION 没有专用 handler，通过任意已注册 handler 的 collectPayloadRelatedResources 解析连接数据
            resourceHandlerRegistry.getAllHandlers().stream().findFirst().ifPresent(
                    h -> h.collectPayloadRelatedResources(payloads, resourceMapsByType, metadataByType, user));

            // 导入 MetadataDefinition（标签），并用 tagIdMap 更新任务的 listtags
            Map<String, String> tagMap = importMetadataDefinitionsAndGetTagMap(payloads, user);
            checkTags(resourceMapsByType, tagMap);

            // diff: 只对有变更（add + update）的任务操作，状态字段不参与对比
            ResourceDiff diff = buildTaskDiff(payloads, user);
            Set<String> changedNames = new HashSet<>();
            diff.getAdd().forEach(item -> changedNames.add(item.getName()));
            diff.getUpdate().forEach(item -> changedNames.add(item.getName()));
            log.info("Task diff: add={}, update={}, recordId={}", diff.getAdd().size(), diff.getUpdate().size(), recordId);

            // ---- 普通任务（migrate / sync / shareCache）----
            Map<String, TaskDto> migrateTasks = (Map<String, TaskDto>) resourceMapsByType.getOrDefault(ResourceType.MIGRATE_TASK, Collections.emptyMap());
            Map<String, TaskDto> syncTasks    = (Map<String, TaskDto>) resourceMapsByType.getOrDefault(ResourceType.SYNC_TASK, Collections.emptyMap());
            Map<String, TaskDto> shareCacheTasks = (Map<String, TaskDto>) resourceMapsByType.getOrDefault(ResourceType.SHARE_CACHE, Collections.emptyMap());

            List<TaskDto> toImportTasks = new ArrayList<>();
            for (Map<String, TaskDto> map : List.of(migrateTasks, syncTasks, shareCacheTasks)) {
                map.values().stream()
                        .filter(t -> changedNames.contains(t.getName()))
                        .forEach(toImportTasks::add);
            }

            // 找出需要导入的任务中，当前在 DB 里处于运行状态的任务，导入前先停止
            Set<String> runningStatuses = Set.of(TaskDto.STATUS_RUNNING, TaskDto.STATUS_SCHEDULING, TaskDto.STATUS_WAIT_RUN);
            List<ObjectId> toImportTaskIds = toImportTasks.stream()
                    .map(TaskDto::getId).filter(Objects::nonNull)
                    .collect(Collectors.toList());
            Map<String, TaskDto> existingTasksById = Collections.emptyMap();
            if (!toImportTaskIds.isEmpty()) {
                existingTasksById = taskService
                        .findAllDto(new Query(Criteria.where("_id").in(toImportTaskIds).and("is_deleted").ne(true)), user)
                        .stream().collect(Collectors.toMap(t -> t.getId().toHexString(), t -> t, (a, b) -> a));
            }
            Set<String> stoppedTaskIds = new HashSet<>();
            for (TaskDto existing : existingTasksById.values()) {
                if (runningStatuses.contains(existing.getStatus())) {
                    log.info("Stopping task '{}' (id={}) before import, status={}", existing.getName(), existing.getId(), existing.getStatus());
                    stopAndWaitTask(existing, user);
                    stoppedTaskIds.add(existing.getId().toHexString());
                }
            }

            // 用 payload 中连接的 _id 查询 DB 里已存在的连接，建立 旧ID -> 连接DTO 的映射
            Map<String, DataSourceConnectionDto> conMap = new HashMap<>();
            Map<String, DataSourceConnectionDto> payloadConnections = (Map<String, DataSourceConnectionDto>) resourceMapsByType
                    .getOrDefault(ResourceType.CONNECTION, Collections.emptyMap());
            if (!payloadConnections.isEmpty()) {
                List<ObjectId> connectionIds = payloadConnections.keySet().stream()
                        .filter(StringUtils::isNotBlank)
                        .map(ObjectId::new)
                        .collect(Collectors.toList());
                Map<String, DataSourceConnectionDto> existingById = connectionIds.isEmpty()
                        ? Collections.emptyMap()
                        : dataSourceService.findAllDto(
                                new Query(Criteria.where("_id").in(connectionIds).and("is_deleted").ne(true)), user)
                            .stream().collect(Collectors.toMap(c -> c.getId().toHexString(), c -> c, (a, b) -> a));
                for (String oldId : payloadConnections.keySet()) {
                    DataSourceConnectionDto existing = existingById.get(oldId);
                    if (existing != null) {
                        conMap.put(oldId, existing);
                        log.info("conMap built: id={}, name={}", oldId, existing.getName());
                    } else {
                        log.warn("conMap build: connection id={} not found in DB, tasks referencing it may fail", oldId);
                    }
                }
                log.info("conMap built from payload connections, payload size={}, matched={}", payloadConnections.size(), conMap.size());
            }

            // 导入变更的普通任务
            Map<String, String> taskIdMap = new HashMap<>();
            Map<String, String> nodeIdMap = new HashMap<>();
            if (!toImportTasks.isEmpty()) {
                refreshBaseDtoLastUpdate(toImportTasks);
                taskService.batchImport(toImportTasks, user, importMode, new ArrayList<>(), conMap, taskIdMap, nodeIdMap, new ArrayList<>());
                List<MetadataInstancesDto> taskMetadata = new ArrayList<>();
                taskMetadata.addAll(metadataByType.getOrDefault(ResourceType.MIGRATE_TASK, Collections.emptyList()));
                taskMetadata.addAll(metadataByType.getOrDefault(ResourceType.SYNC_TASK, Collections.emptyList()));
                taskMetadata.addAll(metadataByType.getOrDefault(ResourceType.SHARE_CACHE, Collections.emptyList()));
                refreshMetadataLastUpdate(taskMetadata);
                metadataInstancesService.batchImport(taskMetadata, user, conMap, taskIdMap, nodeIdMap);
                log.info("Task import completed, count={}", toImportTasks.size());
            }

            // 重启导入前被停止的任务
            for (String stoppedId : stoppedTaskIds) {
                TaskDto imported = taskService.findOne(
                        new Query(Criteria.where("_id").is(new ObjectId(stoppedId)).and("is_deleted").ne(true)), user);
                if (imported != null) {
                    log.info("Restarting task '{}' (id={}) after import", imported.getName(), stoppedId);
                    taskService.start(imported.getId(), user);
                }
            }

            // ---- 校验任务（inspect）----
            Map<String, InspectDto> inspectTasks = (Map<String, InspectDto>) resourceMapsByType.getOrDefault(ResourceType.INSPECT_TASK, Collections.emptyMap());
            List<InspectDto> toImportInspects = inspectTasks.values().stream()
                    .filter(t -> changedNames.contains(t.getName()))
                    .collect(Collectors.toList());

            Set<String> stoppedInspectIds = new HashSet<>();
            for (InspectDto fileInspect : toImportInspects) {
                if (fileInspect.getId() == null) {
                    log.warn("InspectDto has no _id, skip stop check: name={}", fileInspect.getName());
                    continue;
                }
                InspectDto existing = inspectService.findOne(
                        new Query(Criteria.where("_id").is(fileInspect.getId())), user);
                if (existing != null) {
                    String existStatus = existing.getStatus();
                    if (InspectStatusEnum.RUNNING.getValue().equals(existStatus)
                            || InspectStatusEnum.SCHEDULING.getValue().equals(existStatus)) {
                        log.info("Stopping inspect task '{}' (id={}) before import, status={}", existing.getName(), existing.getId(), existStatus);
                        boolean stopped = stopAndWaitInspectTask(existing.getId().toHexString(), existing.getName(), user);
                        if (stopped) {
                            stoppedInspectIds.add(existing.getId().toHexString());
                        } else {
                            log.warn("Inspect task '{}' (id={}) did not stop, skipping import", existing.getName(), existing.getId());
                            String existingId = existing.getId().toHexString();
                            toImportInspects.removeIf(t -> t.getId() != null && existingId.equals(t.getId().toHexString()));
                        }
                    }
                }
            }

            if (!toImportInspects.isEmpty()) {
                refreshBaseDtoLastUpdate(toImportInspects);
                Map<String, String> taskIdToNameMap = buildTaskIdToNameMap(migrateTasks, syncTasks);
                // 打印 conMap 内容，key=导出时旧连接ID，value=导入后新连接ID/名称，用于排查 inspect 数据源找不到的问题
                if (log.isDebugEnabled()) {
                    conMap.forEach((oldId, dto) -> log.debug(
                            "conMap entry: oldId={}, newId={}, name={}",
                            oldId, dto != null ? dto.getId() : "null", dto != null ? dto.getName() : "null"));
                } else {
                    log.info("conMap size={}, keys={}", conMap.size(), conMap.keySet());
                }
                inspectService.importTaskByGroup(toImportInspects, taskIdMap, taskIdToNameMap, conMap, user);
                log.info("Inspect task import completed, count={}", toImportInspects.size());
            }

            // 重启导入前被停止的校验任务，使用 doExecuteInspect(SCHEDULING) 触发正式调度
            for (String stoppedId : stoppedInspectIds) {
                Where restartWhere = new Where();
                restartWhere.put("id", stoppedId);
                InspectDto scheduleDto = new InspectDto();
                scheduleDto.setStatus(InspectStatusEnum.SCHEDULING.getValue());
                inspectService.doExecuteInspect(restartWhere, scheduleDto, user);
            }

            log.info("Async import tasks standalone completed, recordId={}, tasks={}, inspects={}",
                    recordId, toImportTasks.size(), toImportInspects.size());
            updateRecordStatus(recordId, GroupInfoRecordDto.STATUS_COMPLETED, null, new ArrayList<>(), user);
        } catch (Exception e) {
            log.error("Async import tasks standalone failed, recordId={}", recordId, e);
            updateRecordStatus(recordId, GroupInfoRecordDto.STATUS_FAILED, ExceptionUtils.getMessage(e), new ArrayList<>(), user);
            throw new BizException("Group.Import.Failed", e.getMessage());
        }
    }

    /** 校验任务处于这些状态时视为已停止 */
    private static final Set<String> INSPECT_STOPPED_STATUSES = Set.of(
            InspectStatusEnum.DONE.getValue(),
            InspectStatusEnum.PASSED.getValue(),
            InspectStatusEnum.FAILED.getValue(),
            InspectStatusEnum.ERROR.getValue()
    );

    /**
     * 停止校验任务并等待其进入已停止状态，超时后返回 false。
     * 使用 doExecuteInspect(STOPPING) 触发正式停止流程（内部调 inspectTaskStop）。
     * 处理 InterruptedException：恢复中断标志后提前返回 false。
     */
    private boolean stopAndWaitInspectTask(String inspectId, String name, UserDetail user) {
        Where where = new Where();
        where.put("id", inspectId);
        InspectDto stopDto = new InspectDto();
        stopDto.setStatus(InspectStatusEnum.STOPPING.getValue());
        inspectService.doExecuteInspect(where, stopDto, user);

        long timeout = 60_000;
        long start = System.currentTimeMillis();
        while (true) {
            InspectDto found = inspectService.findById(MongoUtils.toObjectId(inspectId));
            if (found == null) return true;
            String currentStatus = found.getStatus();
            if (INSPECT_STOPPED_STATUSES.contains(currentStatus)) {
                return true;
            }
            if (System.currentTimeMillis() - start > timeout) {
                log.error("Inspect task '{}' did not stop within {}ms, current status={}",
                        name, timeout, currentStatus);
                return false;
            }
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("Interrupted while waiting for inspect task '{}' to stop", name);
                return false;
            }
        }
    }

    /**
     * 停止任务并等待其进入 stop 状态，超时后强制停止
     */
    private void stopAndWaitTask(TaskDto task, UserDetail user) {
        taskService.pause(task.getId(), user, false);
        long timeout = 60_000;
        long start = System.currentTimeMillis();
        TaskDto current = task;
        while (!TaskDto.STATUS_STOP.equals(current.getStatus())) {
            if (System.currentTimeMillis() - start > timeout) {
                log.warn("Task stop timeout, forcing stop. taskId={}", task.getId());
                taskService.pause(task.getId(), user, true);
                break;
            }
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            current = taskService.findOne(new Query(Criteria.where("_id").is(task.getId())), user);
            if (current == null) break;
        }
    }

    // ====================== Private helpers ======================

    /** 从任务 DTO 集合中构建 oldTaskId → taskName 映射，用于校验任务 flowId 按名称解析 */
    @SuppressWarnings("unchecked")
    private Map<String, String> buildTaskIdToNameMap(Map<String, TaskDto>... taskMaps) {
        Map<String, String> result = new HashMap<>();
        for (Map<String, TaskDto> m : taskMaps) {
            m.values().forEach(t -> {
                if (t.getId() != null && StringUtils.isNotBlank(t.getName())) {
                    result.put(t.getId().toHexString(), t.getName());
                }
            });
        }
        return result;
    }

    private Map<String, List<TaskUpAndLoadDto>> parseImportPayloads(MultipartFile file) throws IOException {
        GroupTransferStrategy strategy = transferStrategyRegistry.getStrategy(GroupTransferType.FILE);
        return strategy.parseImportPayloads(file);
    }

    /**
     * 对外暴露的 parseImportPayloads，供 Controller 调用（用于 /import/users 等独立导入接口）。
     */
    public Map<String, List<TaskUpAndLoadDto>> parseImportPayloadsPublic(MultipartFile file) throws IOException {
        return parseImportPayloads(file);
    }

    /** 连接比对重要字段（精确比对+记录 from/to）。config 全量比对不依赖此列表 */
    private static final List<String> CONNECTION_IMPORTANT_FIELDS = Arrays.asList(
            "name",                     // 连接名称
            "connection_type",          // Source/Target/Source&Target
            "shareCdcEnable",           // 共享CDC开关
            "accessNodeType",           // 分配引擎模式
            "accessNodeProcessIdList",  // 分配引擎列表
            "heartbeatEnable",          // 是否开启心跳功能
            "schemaUpdateHour",         // 自动定时加载schema
            "openTableExcludeFilter",   // 是否开启表名过滤
            "table_filter",             // 包含表
            "tableExcludeFilter"        // 排除表
    );

    /** 顶层字段名到 getter 的反射式访问 */
    private static Object getTopLevelFieldValue(DataSourceConnectionDto conn, String field) {
        if (conn == null || field == null) return null;
        return switch (field) {
            case "name" -> conn.getName();
            case "connection_type" -> conn.getConnection_type();
            case "shareCdcEnable" -> conn.getShareCdcEnable();
            case "accessNodeType" -> conn.getAccessNodeType();
            case "accessNodeProcessIdList" -> conn.getAccessNodeProcessIdList();
            case "heartbeatEnable" -> conn.getHeartbeatEnable();
            case "schemaUpdateHour" -> conn.getSchemaUpdateHour();
            case "openTableExcludeFilter" -> conn.getOpenTableExcludeFilter();
            case "table_filter" -> conn.getTable_filter();
            case "tableExcludeFilter" -> conn.getTableExcludeFilter();
            default -> null;
        };
    }

    private ResourceDiff buildConnectionDiff(Map<String, List<TaskUpAndLoadDto>> payloads, UserDetail user) {
        ResourceDiff diff = new ResourceDiff();
        List<TaskUpAndLoadDto> connPayload = payloads.getOrDefault("Connection.json", Collections.emptyList());

        // Parse file connections (deduplicated by _id)
        Map<String, DataSourceConnectionDto> fileConnsById = new LinkedHashMap<>();
        for (TaskUpAndLoadDto item : connPayload) {
            if (!GroupConstants.COLLECTION_CONNECTION.equals(item.getCollectionName())) continue;
            DataSourceConnectionDto dto = parseConnectionDto(item.getJson());
            if (dto == null || dto.getId() == null) {
                log.warn("Connection has no _id, skip diff: name={}", dto != null ? dto.getName() : "null");
                continue;
            }
            fileConnsById.putIfAbsent(dto.getId().toHexString(), dto);
        }
        if (fileConnsById.isEmpty()) return diff;

        // Batch-query existing connections by _id
        List<ObjectId> fileConnObjectIds = fileConnsById.values().stream()
                .map(DataSourceConnectionDto::getId)
                .collect(Collectors.toList());
        Map<String, DataSourceConnectionDto> existingById = dataSourceService
                .findAllDto(new Query(Criteria.where("_id").in(fileConnObjectIds).and("is_deleted").ne(true)), user)
                .stream().collect(Collectors.toMap(c -> c.getId().toHexString(), c -> c, (a, b) -> a));

        // Batch-query definitions by pdkHash
        Set<String> pdkHashes = new HashSet<>();
        fileConnsById.values().forEach(c -> { if (c.getPdkHash() != null) pdkHashes.add(c.getPdkHash()); });
        existingById.values().forEach(c -> { if (c.getPdkHash() != null) pdkHashes.add(c.getPdkHash()); });
        Map<String, DataSourceDefinitionDto> defByPdkHash = pdkHashes.isEmpty()
                ? Collections.emptyMap()
                : dataSourceDefinitionService.findByPdkHashList(pdkHashes, user)
                    .stream().collect(Collectors.toMap(
                        DataSourceDefinitionDto::getPdkHash, d -> d,
                        GroupInfoService::preferHigherPdkApiBuild));

        // Inject vault secrets into file connections before comparison
        Map<String, String> vaultSecrets = parseVaultSecrets(payloads);
        if (MapUtils.isNotEmpty(vaultSecrets)) {
            for (DataSourceConnectionDto fileConn : fileConnsById.values()) {
                try {
                    String pdkHash = fileConn.getPdkHash();
                    DataSourceDefinitionDto def = pdkHash != null ? defByPdkHash.get(pdkHash) : null;
                    ResourceHandler.injectVaultSecretsToConnection(fileConn, vaultSecrets, def);
                } catch (Exception e) {
                    log.warn("Vault inject failed for connection '{}' during diff, skipping: {}",
                            fileConn.getName(), e.getMessage());
                }
            }
        }

        // 预览必须跑与真实导入**同一套**保留逻辑，否则它报的是一件不会发生的变更。
        // 导入侧 preserveExistingSecrets 做两件事，这里逐件对齐：
        //   ① restoreMissingSecretsFromExisting —— 受 packageSecretsMasked 管辖（保真包里
        //      空缺就是用户的真实配置），且**不受 vaultSecrets 是否为空影响**，与
        //      importGroupInfo 那条路径的注释同源：最危险的正是「没带 vault」。
        //   ② restoreDatabaseAndSchemaWhenDsnOmitsThem —— 不受包类型管辖（[ADR-0036] D10 第二行）。
        // 不复用 preserveExistingSecrets 本体：它按连接逐条 findById，而这里 existingById
        // 已经批量load好了，再查一遍就是把刚去掉的 N+1 又加回来。
        boolean restoreMissingOnDiff = packageSecretsMasked(payloads);
        for (Map.Entry<String, DataSourceConnectionDto> preserveEntry : fileConnsById.entrySet()) {
            DataSourceConnectionDto fileConn = preserveEntry.getValue();
            DataSourceConnectionDto existingConn = existingById.get(preserveEntry.getKey());
            if (existingConn == null) {
                continue;   // 目标还没有这条连接 ⇒ 没有可保留的既有值，预览就是 add
            }
            try {
                String pdkHash = fileConn.getPdkHash();
                DataSourceDefinitionDto def = pdkHash != null ? defByPdkHash.get(pdkHash) : null;
                if (restoreMissingOnDiff) {
                    ResourceHandler.restoreMissingSecretsFromExisting(fileConn, existingConn, def);
                }
                ResourceHandler.restoreDatabaseAndSchemaWhenDsnOmitsThem(fileConn, existingConn, def, vaultSecrets);
            } catch (Exception e) {
                // 与上面的注入循环同样的姿势：预览不该因为一条连接算不出来就整份失败
                log.warn("Preserve-on-diff failed for connection '{}', showing the raw package value: {}",
                        fileConn.getName(), e.getMessage());
            }
        }

        for (Map.Entry<String, DataSourceConnectionDto> entry : fileConnsById.entrySet()) {
            String key = entry.getKey();
            DataSourceConnectionDto fileConn = entry.getValue();
            String name = fileConn.getName();
            DataSourceConnectionDto existingConn = existingById.get(key);
            if (existingConn == null) {
                ResourceDiffItem item = new ResourceDiffItem(name, null);
                item.setDatabaseType(fileConn.getDatabase_type());
                item.setConnectionType(fileConn.getConnection_type());
                diff.getAdd().add(item);
            } else {
                // Resolve definition (prefer existing connection's pdkHash, fallback to file's)
                String pdkHash = existingConn.getPdkHash() != null ? existingConn.getPdkHash() : fileConn.getPdkHash();
                DataSourceDefinitionDto definition = pdkHash != null ? defByPdkHash.get(pdkHash) : null;

                List<FieldChange> changes = getConnectionChangedFields(fileConn, existingConn);
                if (!changes.isEmpty()) {
                    ResourceDiffItem item = new ResourceDiffItem(existingConn.getName(), null, changes);
                    // Build fieldLabels from spec.json
                    if (definition != null) {
                        Map<String, String> configPathToLabel = ResourceHandler.buildConfigPathToLabelMap(definition);
                        Map<String, String> fieldLabels = new HashMap<>();
                        for (FieldChange change : changes) {
                            String fieldName = change.getField();
                            if (fieldName.startsWith("config.")) {
                                String configKey = fieldName.substring("config.".length());
                                String label = configPathToLabel.get(configKey);
                                if (label != null) fieldLabels.put(fieldName, label);
                            }
                        }
                        if (!fieldLabels.isEmpty()) item.setFieldLabels(fieldLabels);
                    }
                    diff.getUpdate().add(item);
                }
            }
        }
        return diff;
    }

    private List<FieldChange> getConnectionChangedFields(
            DataSourceConnectionDto fileConn,
            DataSourceConnectionDto existingConn) {
        List<FieldChange> changes = new ArrayList<>();

        // 1. 顶层字段比对
        for (String field : CONNECTION_IMPORTANT_FIELDS) {
            Object from = getTopLevelFieldValue(existingConn, field);
            Object to = getTopLevelFieldValue(fileConn, field);
            addFieldChange(changes, field, from, to);
        }

        // 2. Config 全字段精确比对
        Map<String, Object> fileConfig = normalizeConfigForComparison(fileConn.getConfig());
        Map<String, Object> existingConfig = normalizeConfigForComparison(existingConn.getConfig());
        Map<String, Object> existingConfigFiltered = filterToFileKeys(fileConfig, existingConfig);

        Set<String> allConfigKeys = new LinkedHashSet<>();
        if (fileConfig != null) allConfigKeys.addAll(fileConfig.keySet());
        if (existingConfigFiltered != null) allConfigKeys.addAll(existingConfigFiltered.keySet());

        for (String configPath : allConfigKeys) {
            Object from = existingConfigFiltered != null ? existingConfigFiltered.get(configPath) : null;
            Object to = fileConfig != null ? fileConfig.get(configPath) : null;
            if (jsonEqual(from, to)) continue;

            if (MASKED_DISPLAY_CONFIG_PATHS.contains(configPath) || isSslField(configPath)) {
                changes.add(new FieldChange("config." + configPath, "******", "******"));
            } else if (URI_DISPLAY_API_KEYS.contains(configPath)) {
                changes.add(new FieldChange("config." + configPath, maskUriValue(from), maskUriValue(to)));
            } else {
                changes.add(new FieldChange("config." + configPath,
                        redactSslValue(from, false), redactSslValue(to, false)));
            }
        }

        return changes;
    }


    private void addFieldChange(List<FieldChange> changes, String field, Object from, Object to) {
        if (!Objects.equals(from, to)) changes.add(new FieldChange(field, from, to));
    }

    /** Config paths whose old and new values must be masked in the import preview. */
    private static final Set<String> MASKED_DISPLAY_CONFIG_PATHS = Set.of(
            "database_password", ResourceHandler.PRIVATE_KEY_CONFIG_PATH, ResourceHandler.RAW_REDO_KEY_PASSWORD_CONFIG_PATH
    );

    /** 需要智能 mask 的 URI 类 apiServerKey：MongoDB URI 只 mask 密码部分，其他 URI 全部 mask */
    private static final Set<String> URI_DISPLAY_API_KEYS = Set.of(
            "database_uri"
    );

    /**
     * 对 URI 值进行智能 mask：
     * <ul>
     *   <li>尝试用 MongoDB {@link ConnectionString} 解析，成功则只将密码替换为 ******</li>
     *   <li>解析失败（非 MongoDB URI）则整个值替换为 ******</li>
     *   <li>null 值返回 null</li>
     * </ul>
     */
    static Object maskUriValue(Object value) {
        if (value == null) return null;
        String uri = String.valueOf(value);
        try {
            ConnectionString cs = new ConnectionString(uri);
            char[] pwd = cs.getPassword();
            if (pwd != null && pwd.length > 0) {
                String username = cs.getUsername();
                // 在原始 URI 中定位 username: 和 @ 之间的部分（即 URL 编码的密码），替换为 ******
                String prefix = username + ":";
                int credStart = uri.indexOf("//") + 2;
                int pwdStart = uri.indexOf(prefix, credStart) + prefix.length();
                int pwdEnd = uri.indexOf("@", pwdStart);
                if (pwdStart > prefix.length() && pwdEnd > pwdStart) {
                    return uri.substring(0, pwdStart) + "******" + uri.substring(pwdEnd);
                }
            }
            // MongoDB URI 但没有密码，原样返回
            return uri;
        } catch (Exception e) {
            // ConnectionString 解析失败（例如 mongodb+srv DNS 解析异常），尝试字符串级别 mask 密码
            if (uri.startsWith("mongodb://") || uri.startsWith("mongodb+srv://")) {
                int credStart = uri.indexOf("//") + 2;
                int atSign = uri.indexOf("@", credStart);
                int colon = uri.indexOf(":", credStart);
                if (colon > credStart && atSign > colon) {
                    // 存在 user:password@host 格式，mask 密码部分
                    return uri.substring(0, colon + 1) + "******" + uri.substring(atSign);
                }
                // MongoDB URI 但无密码格式，原样返回
                return uri;
            }
            // 非 MongoDB URI，全部 mask
            return "******";
        }
    }

    /** 移除 config 中环境相关字段，返回用于对比的副本。敏感字段保留以参与比对。 */
    private Map<String, Object> normalizeConfigForComparison(Map<String, Object> config) {
        if (config == null) return null;
        Map<String, Object> copy = new HashMap<>(config);
        CONFIG_ENV_EXCLUDED_FIELDS.forEach(copy::remove);
        return copy;
    }

    /**
     * 从 existingConfig 中只保留 fileConfig 中存在的 key。
     * 文件中没有的字段说明导出时被剔除（如 uri、加密密码等），导入时不会覆盖，不应参与 diff 比较。
     */
    private Map<String, Object> filterToFileKeys(Map<String, Object> fileConfig, Map<String, Object> existingConfig) {
        if (fileConfig == null || existingConfig == null) return existingConfig;
        Map<String, Object> filtered = new HashMap<>();
        for (String key : fileConfig.keySet()) {
            if (existingConfig.containsKey(key)) {
                filtered.put(key, existingConfig.get(key));
            }
        }
        return filtered;
    }

    private DataSourceConnectionDto parseConnectionDto(String json) {
        if (StringUtils.isBlank(json)) return null;
        try {
            return JsonUtil.parseJsonUseJackson(json, DataSourceConnectionDto.class);
        } catch (Exception e) {
            log.warn("Failed to parse DataSourceConnectionDto from JSON for diff comparison", e);
            return null;
        }
    }

    /**
     * 这批 id 中在目标环境已处于删除态（is_deleted 已置位，或仍停在 deleting / delete_failed）的任务 id。
     * 这类记录不参与配置比对：删除时任务被改过名，比对只会产出一条无意义的 name 变更，而不会触发恢复。
     */
    private Set<String> findDeletedTaskIds(Collection<ObjectId> taskIds, UserDetail user) {
        if (CollectionUtils.isEmpty(taskIds)) {
            return Collections.emptySet();
        }
        return taskService.findAll(TaskDeletionState.deletedQuery(taskIds), user).stream()
                .map(task -> task.getId().toHexString())
                .collect(Collectors.toSet());
    }

    private ResourceDiff buildTaskDiff(Map<String, List<TaskUpAndLoadDto>> payloads, UserDetail user) {
        ResourceDiff diff = new ResourceDiff();

        // Collect parsed TaskDto entries with their display type
        List<Map.Entry<TaskDto, String>> fileTaskEntries = new ArrayList<>();
        for (TaskUpAndLoadDto item : payloads.getOrDefault("MigrateTask.json", Collections.emptyList())) {
            if (GroupConstants.COLLECTION_TASK.equals(item.getCollectionName())) {
                TaskDto dto = parseTaskDto(item.getJson());
                if (dto != null && StringUtils.isNotBlank(dto.getName())) {
                    fileTaskEntries.add(Map.entry(dto, "migrate"));
                }
            }
        }
        for (TaskUpAndLoadDto item : payloads.getOrDefault("SyncTask.json", Collections.emptyList())) {
            if (GroupConstants.COLLECTION_TASK.equals(item.getCollectionName())) {
                TaskDto dto = parseTaskDto(item.getJson());
                if (dto != null && StringUtils.isNotBlank(dto.getName())) {
                    fileTaskEntries.add(Map.entry(dto, "sync"));
                }
            }
        }

        // Regular tasks: query DB by _id then config-compare (mirrors checkTaskConfig logic)
        if (!fileTaskEntries.isEmpty()) {
            // 过滤掉没有 _id 的任务
            fileTaskEntries.removeIf(e -> {
                if (e.getKey().getId() == null) {
                    log.warn("Task has no _id, skip diff: name={}", e.getKey().getName());
                    return true;
                }
                return false;
            });
            List<ObjectId> regularTaskIds = fileTaskEntries.stream()
                    .map(e -> e.getKey().getId())
                    .collect(Collectors.toList());
            Map<String, TaskDto> existingByKey = regularTaskIds.isEmpty()
                    ? Collections.emptyMap()
                    : taskService
                        .findAllDto(new Query(Criteria.where("_id").in(regularTaskIds).and("is_deleted").ne(true)), user)
                        .stream().collect(Collectors.toMap(t -> t.getId().toHexString(), t -> t, (a, b) -> a));
            // 已删除的任务必须算作变更（恢复），否则误删的任务再导入也找不回来。
            // 只有删除是特例，其余运行状态差异仍按无变化处理。
            Set<String> deletedTaskIds = findDeletedTaskIds(regularTaskIds, user);
            for (Map.Entry<TaskDto, String> entry : fileTaskEntries) {
                TaskDto fileTask = entry.getKey();
                String type = entry.getValue();
                String fileTaskId = fileTask.getId().toHexString();
                TaskDto existingTask = deletedTaskIds.contains(fileTaskId) ? null : existingByKey.get(fileTaskId);
                if (existingTask == null) {
                    ResourceDiffItem item = new ResourceDiffItem(fileTask.getName(), type);
                    item.setSyncType(fileTask.getType());
                    item.setTableMapping(extractTableMapping(fileTask));
                    diff.getAdd().add(item);
                } else {
                    // normalize ownerId (same as checkTaskConfig) before comparing
                    if (fileTask.getDag() != null) {
                        fileTask.getDag().setOwnerId(null);
                    }
                    DagChangeDetail dagChangeDetail = new DagChangeDetail();
                    List<FieldChange> changes = TaskConfigCompareUtil.getDetailedChanges(fileTask, existingTask, dagChangeDetail);
                    if (!changes.isEmpty() || dagChangeDetail.hasChanges()) {
                        ResourceDiffItem diffItem = new ResourceDiffItem(fileTask.getName(), type, changes);
                        if (dagChangeDetail.hasChanges()) {
                            diffItem.setDagChangeDetail(dagChangeDetail);
                        }
                        diff.getUpdate().add(diffItem);
                    }
                    // config equal → no change, skip
                }
            }
        }

        // Inspect/validate tasks: parse full DTO and do field-level comparison
        for (TaskUpAndLoadDto item : payloads.getOrDefault("InspectTask.json", Collections.emptyList())) {
            if (!GroupConstants.COLLECTION_INSPECT.equals(item.getCollectionName())) continue;
            InspectDto fileInspect = parseInspectDto(item.getJson());
            if (fileInspect == null || StringUtils.isBlank(fileInspect.getName())) continue;
            InspectDto existingInspect = null;
            if (fileInspect.getId() != null) {
                Query idQuery = new Query(Criteria.where("_id").is(fileInspect.getId()).and("is_deleted").ne(true));
                existingInspect = inspectService.findOne(idQuery, user);
            }
            if (existingInspect == null && StringUtils.isNotBlank(fileInspect.getName())) {
                // Fallback: query by name when _id is absent or not found
                List<InspectDto> foundByName = inspectService.findByName(fileInspect.getName());
                if (foundByName != null && !foundByName.isEmpty()) {
                    existingInspect = foundByName.get(0);
                }
            }
            if (existingInspect == null) {
                diff.getAdd().add(new ResourceDiffItem(fileInspect.getName(), "validate"));
            } else {
                List<FieldChange> changes = getInspectChangedFields(fileInspect, existingInspect);
                if (!changes.isEmpty()) {
                    diff.getUpdate().add(new ResourceDiffItem(fileInspect.getName(), "validate", changes));
                }
                // config equal → no change, skip
            }
        }

        return diff;
    }

    private LinkedHashMap<String, String> extractTableMapping(TaskDto task) {
        LinkedHashMap<String, String> mapping = new LinkedHashMap<>();
        DAG dag = task.getDag();
        if (dag == null) return mapping;

        String syncType = task.getSyncType();
        if ("migrate".equals(syncType)) {
            List<Node> targets = dag.getTargets();
            if (targets != null) {
                for (Node target : targets) {
                    if (target instanceof DatabaseNode) {
                        DatabaseNode dbNode = (DatabaseNode) target;
                        List<SyncObjects> syncObjects = dbNode.getSyncObjects();
                        if (syncObjects != null) {
                            for (SyncObjects so : syncObjects) {
                                if ("table".equals(so.getType())) {
                                    LinkedHashMap<String, String> relation = so.getTableNameRelation();
                                    if (relation != null) {
                                        mapping.putAll(relation);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        } else if ("sync".equals(syncType)) {
            List<Node> targets = dag.getTargets();
            if (targets != null) {
                for (Node target : targets) {
                    if (target instanceof TableNode) {
                        String targetTableName = ((TableNode) target).getTableName();
                        List<TableNode> sourceNodes = dag.getSourceTableNodes(target.getId());
                        if (sourceNodes != null && !sourceNodes.isEmpty()) {
                            for (TableNode src : sourceNodes) {
                                mapping.put(src.getTableName(), targetTableName);
                            }
                        } else {
                            List<Node> sources = dag.getSources();
                            if (sources != null) {
                                for (Node source : sources) {
                                    if (source instanceof TableNode) {
                                        mapping.put(((TableNode) source).getTableName(), targetTableName);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        return mapping;
    }

    private Map<String, List<TaskUpAndLoadDto>> filterPayloadsByTaskType(
            Map<String, List<TaskUpAndLoadDto>> payloads, String taskTypeKey) {
        Map<String, List<TaskUpAndLoadDto>> filtered = new HashMap<>(payloads);

        // 1. Build oldTaskId → taskName from all task payloads
        Map<String, String> allTaskIdToName = new HashMap<>();
        for (String key : List.of("MigrateTask.json", "SyncTask.json")) {
            for (TaskUpAndLoadDto item : payloads.getOrDefault(key, Collections.emptyList())) {
                if (GroupConstants.COLLECTION_TASK.equals(item.getCollectionName())) {
                    TaskDto dto = parseTaskDto(item.getJson());
                    if (dto != null && dto.getId() != null && StringUtils.isNotBlank(dto.getName())) {
                        allTaskIdToName.put(dto.getId().toHexString(), dto.getName());
                    }
                }
            }
        }

        // 2. Collect target type task names
        Set<String> targetTaskNames = new HashSet<>();
        for (TaskUpAndLoadDto item : payloads.getOrDefault(taskTypeKey, Collections.emptyList())) {
            if (GroupConstants.COLLECTION_TASK.equals(item.getCollectionName())) {
                TaskDto dto = parseTaskDto(item.getJson());
                if (dto != null && StringUtils.isNotBlank(dto.getName())) {
                    targetTaskNames.add(dto.getName());
                }
            }
        }

        // 3. Remove the other task type
        if ("MigrateTask.json".equals(taskTypeKey)) {
            filtered.remove("SyncTask.json");
        } else {
            filtered.remove("MigrateTask.json");
        }

        // 4. Filter InspectTask: keep only inspects whose flowId maps to a target type task
        List<TaskUpAndLoadDto> allInspects = filtered.getOrDefault("InspectTask.json", Collections.emptyList());
        if (!allInspects.isEmpty()) {
            List<TaskUpAndLoadDto> filteredInspects = allInspects.stream()
                    .filter(item -> {
                        if (!GroupConstants.COLLECTION_INSPECT.equals(item.getCollectionName())) return false;
                        InspectDto inspect = parseInspectDto(item.getJson());
                        if (inspect == null || StringUtils.isBlank(inspect.getFlowId())) return false;
                        String taskName = allTaskIdToName.get(inspect.getFlowId());
                        return taskName != null && targetTaskNames.contains(taskName);
                    })
                    .collect(Collectors.toList());
            filtered.put("InspectTask.json", filteredInspects);
        }

        return filtered;
    }

    private TaskDto parseTaskDto(String json) {
        if (StringUtils.isBlank(json)) return null;
        try {
            return JsonUtil.parseJsonUseJackson(json, TaskDto.class);
        } catch (Exception e) {
            log.warn("Failed to parse TaskDto from JSON for diff comparison", e);
            return null;
        }
    }

    private InspectDto parseInspectDto(String json) {
        if (StringUtils.isBlank(json)) return null;
        try {
            return JsonUtil.parseJsonUseJackson(json, InspectDto.class);
        } catch (Exception e) {
            log.warn("Failed to parse InspectDto from JSON for diff comparison", e);
            return null;
        }
    }

    private List<FieldChange> getInspectChangedFields(InspectDto fileInspect, InspectDto existingInspect) {
        List<FieldChange> changes = new ArrayList<>();
        // from = existingInspect (DB), to = fileInspect (import)
        addFieldChange(changes, "name", existingInspect.getName(), fileInspect.getName());
        addFieldChange(changes, "flowId", existingInspect.getFlowId(), fileInspect.getFlowId());
        addFieldChange(changes, "mode", existingInspect.getMode(), fileInspect.getMode());
        addFieldChange(changes, "inspectMethod", existingInspect.getInspectMethod(), fileInspect.getInspectMethod());
        addFieldChange(changes, "inspectDifferenceMode", existingInspect.getInspectDifferenceMode(), fileInspect.getInspectDifferenceMode());
        addFieldChangeJson(changes, "timing", existingInspect.getTiming(), fileInspect.getTiming());
        addFieldChangeJson(changes, "limit", existingInspect.getLimit(), fileInspect.getLimit());
        addFieldChange(changes, "enabled", existingInspect.getEnabled(), fileInspect.getEnabled());
        addFieldChange(changes, "roundingMode", existingInspect.getRoundingMode(), fileInspect.getRoundingMode());
        // byFirstCheckId 是跨环境迁移后无意义的关联字段，不参与对比
        addFieldChange(changes, "browserTimezoneOffset", existingInspect.getBrowserTimezoneOffset(), fileInspect.getBrowserTimezoneOffset());
        addFieldChange(changes, "cdcDuration", existingInspect.getCdcDuration(), fileInspect.getCdcDuration());
        addFieldChange(changes, "checkTableThreadNum", existingInspect.getCheckTableThreadNum(), fileInspect.getCheckTableThreadNum());
        addFieldChangeJson(changes, "alarmSettings", existingInspect.getAlarmSettings(), fileInspect.getAlarmSettings());
        if (!inspectTasksEqual(fileInspect.getTasks(), existingInspect.getTasks())) {
            changes.add(new FieldChange("tasks", existingInspect.getTasks(), fileInspect.getTasks()));
        }
        return changes;
    }

    private void addFieldChangeJson(List<FieldChange> changes, String field, Object from, Object to) {
        if (from == null && to == null) return;
        if (from == null || to == null) { changes.add(new FieldChange(field, from, to)); return; }
        try {
            if (!Objects.equals(JsonUtil.toJsonUseJackson(from), JsonUtil.toJsonUseJackson(to))) {
                changes.add(new FieldChange(field, from, to));
            }
        } catch (Exception e) {
            if (!Objects.equals(from, to)) changes.add(new FieldChange(field, from, to));
        }
    }

    private boolean inspectTasksEqual(List<com.tapdata.tm.inspect.bean.Task> fileTasks,
                                      List<com.tapdata.tm.inspect.bean.Task> existingTasks) {
        if (fileTasks == null && existingTasks == null) return true;
        if (fileTasks == null || existingTasks == null) return false;
        if (fileTasks.size() != existingTasks.size()) return false;
        List<Map<String, Object>> normFile = fileTasks.stream()
                .map(this::normalizeInspectTask)
                .sorted(Comparator.comparing(this::buildInspectTaskKey))
                .collect(Collectors.toList());
        List<Map<String, Object>> normExisting = existingTasks.stream()
                .map(this::normalizeInspectTask)
                .sorted(Comparator.comparing(this::buildInspectTaskKey))
                .collect(Collectors.toList());
        try {
            return Objects.equals(JsonUtil.toJsonUseJackson(normFile), JsonUtil.toJsonUseJackson(normExisting));
        } catch (Exception e) {
            log.warn("Failed to compare inspect task lists", e);
            return false;
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> normalizeInspectTask(com.tapdata.tm.inspect.bean.Task task) {
        try {
            Map<String, Object> map = JsonUtil.parseJsonUseJackson(
                    JsonUtil.toJsonUseJackson(task), new TypeReference<Map<String, Object>>() {});
            if (map == null) return Collections.emptyMap();
            map.remove("taskId");
            for (String side : new String[]{"source", "target"}) {
                Object sideObj = map.get(side);
                if (sideObj instanceof Map) {
                    ((Map<String, Object>) sideObj).remove("connectionId");
                    ((Map<String, Object>) sideObj).remove("nodeId");
                }
            }
            return canonicalizeInspectJson(map);
        } catch (Exception e) {
            log.warn("Failed to normalize inspect task item", e);
            return Collections.emptyMap();
        }
    }

    private Map<String, Object> canonicalizeInspectJson(Map<String, Object> value) {
        Map<String, Object> canonical = new TreeMap<>();
        for (Map.Entry<String, Object> entry : value.entrySet()) {
            canonical.put(entry.getKey(), canonicalizeInspectJsonValue(entry.getValue()));
        }
        return canonical;
    }

    @SuppressWarnings("unchecked")
    private Object canonicalizeInspectJsonValue(Object value) {
        if (value instanceof Map) {
            return canonicalizeInspectJson((Map<String, Object>) value);
        }
        if (value instanceof List) {
            List<Object> canonical = new ArrayList<>(((List<?>) value).size());
            for (Object item : (List<?>) value) canonical.add(canonicalizeInspectJsonValue(item));
            return canonical;
        }
        return value;
    }

    private String buildInspectTaskKey(Map<String, Object> normalizedTask) {
        // Sort by the complete comparison payload so custom queries and other task fields
        // disambiguate tasks that share the same source/target table identity.
        String json = JsonUtil.toJsonUseJackson(normalizedTask);
        return json != null ? json : "";
    }

    /**
     * API 对比时排除的顶层字段：环境派生 / 运行时状态，<b>两侧对称剔除</b>（本方法对文件侧与 DB 侧
     * 各跑一次）。逐条「它为什么不是用户可编辑内容」的理由见 [ADR-0037] D2，实测依据见
     * {@code research/2026-08-module-diff-noise.md}。
     *
     * <p><b>复用既有两份常量而不是抄字符串</b>：它们将来增补运行时字段时本表要跟着走，抄一份就等于
     * 埋下「新字段不被排除、噪声悄悄回来」的下一次同类 bug。</p>
     *
     * <p>⚠ {@code connectionId} / {@code connection} <b>刻意不在表内</b>：{@code datasource} 已被排除，
     * 若把这两个也排除，「用户把 API 改指到另一个连接」就一条证据都不剩。{@code connectionName} /
     * {@code connectionType} 可以排除，正因为改连接必然连带改 {@code connectionId}。</p>
     */
    private static final Set<String> MODULE_EXCLUDED_FIELDS;

    static {
        Set<String> excluded = new HashSet<>();
        // id / customId / createTime / last_updated / lastUpdBy / createUser / permissionActions
        excluded.addAll(BASE_DTO_VOLATILE_FIELDS);
        // last_updated / lastUpdate / last_user_name —— 导出侧剔这三个、DB 侧不剔，本行让两侧对齐。
        // 边际贡献只有后两个（last_updated 已由上一行覆盖），而 ModulesDto 今天产不出它们 ——
        // 留着是为了导出侧这份清单将来增补时 DB 侧自动跟上，不是为了修今天的某一条噪声。
        excluded.addAll(COMMON_VOLATILE_FIELDS);
        excluded.addAll(Arrays.asList(
                "datasource", "status", "isDeleted",
                // 属主 / 账号 / 凭据。user_id 落进 JSON 的是父类 BaseDto.userId（@JsonProperty("user_id")）；
                // email 是小写（Jackson 取 Lombok 的 getEmail()），写成 "Email" 排不掉
                "user_id", "user", "access_token", "email",
                // 目标环境的发布状态（status 已排除，它是漏网的同类）
                "publishStatus",
                // 运行统计：目标一有流量就变，且包里带的是源环境的值
                "visitCount", "latency", "responseTime", "reqBytes", "resRows", "failRate",
                // 导入时由 ModulesService.updateConnectionIds 整体用目标连接的名字与类型覆写
                "connectionName", "connectionType"));
        MODULE_EXCLUDED_FIELDS = Collections.unmodifiableSet(excluded);
    }

    /** 一个 {@code Field} 参与比对的全部键：名与别名（[ADR-0037] D3）。其余约 70 个属性一律不比。 */
    private static final Set<String> FIELD_COMPARED_KEYS = Set.of("field_name", "field_alias");

    private static final Set<String> CONFIG_ENV_EXCLUDED_FIELDS = Collections.emptySet();

    private ResourceDiff buildApiDiff(Map<String, List<TaskUpAndLoadDto>> payloads, UserDetail user) {
        ResourceDiff diff = new ResourceDiff();

        // 解析文件中的 Module，以 _id 为 key 去重
        Map<String, Map<String, Object>> fileModulesById = new LinkedHashMap<>();
        // 归一化图从 [ADR-0037] 起是刻意有损的（connectionName 等已被排除），展示值另存一份原始 DTO
        Map<String, ModulesDto> fileDtoById = new LinkedHashMap<>();
        for (TaskUpAndLoadDto item : payloads.getOrDefault("Module.json", Collections.emptyList())) {
            if (!GroupConstants.COLLECTION_MODULES.equals(item.getCollectionName())) continue;
            Map<String, Object> normalized = normalizeModuleForComparison(item.getJson());
            if (normalized == null) continue;
            ModulesDto parsedDto = JsonUtil.parseJsonUseJackson(item.getJson(), ModulesDto.class);
            if (parsedDto == null || parsedDto.getId() == null) {
                log.warn("Module has no _id, skip diff: name={}", normalized.get("name"));
                continue;
            }
            fileModulesById.putIfAbsent(parsedDto.getId().toHexString(), normalized);
            fileDtoById.putIfAbsent(parsedDto.getId().toHexString(), parsedDto);
        }
        if (fileModulesById.isEmpty()) return diff;

        // 批量查询 DB 中同 _id 的 Module
        List<ObjectId> fileModuleObjectIds = fileModulesById.keySet().stream()
                .map(ObjectId::new)
                .collect(Collectors.toList());
        Map<String, ModulesDto> existingById = modulesService
                .findAllDto(new Query(Criteria.where("_id").in(fileModuleObjectIds).and("is_deleted").ne(true)), user)
                .stream().collect(Collectors.toMap(m -> m.getId().toHexString(), m -> m, (a, b) -> a));

        for (Map.Entry<String, Map<String, Object>> entry : fileModulesById.entrySet()) {
            String key = entry.getKey();
            Map<String, Object> fileNormalized = entry.getValue();
            String name = (String) fileNormalized.get("name");
            ModulesDto existingModule = existingById.get(key);
            if (existingModule == null) {
                ResourceDiffItem item = new ResourceDiffItem(name, null);
                // 展示值取自原始 DTO：归一化图已排除 connectionName，从它读会静默拿到 null（[ADR-0037] D5）
                ModulesDto fileDto = fileDtoById.get(key);
                if (fileDto != null) {
                    item.setApiPath(fileDto.getPath());
                    item.setApiConnectionName(fileDto.getConnectionName());
                    item.setApiTableName(fileDto.getTableName());
                }
                diff.getAdd().add(item);
            } else {
                Map<String, Object> existingNormalized = normalizeModuleForComparison(JsonUtil.toJsonUseJackson(existingModule));
                List<FieldChange> changedFields = getModuleChangedFields(fileNormalized, existingNormalized);
                if (!changedFields.isEmpty()) {
                    diff.getUpdate().add(new ResourceDiffItem(name, null, changedFields));
                }
                // 内容一致 → 跳过
            }
        }
        return diff;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> normalizeModuleForComparison(String json) {
        if (StringUtils.isBlank(json)) return null;
        try {
            Map<String, Object> map = JsonUtil.parseJsonUseJackson(json, new TypeReference<Map<String, Object>>() {});
            if (map == null) return null;
            // 移除顶层排除字段
            MODULE_EXCLUDED_FIELDS.forEach(map::remove);
            // 四处 Field 数组各自归约成 {field_name, field_alias}（[ADR-0037] D3）。归约之后
            // ARRAY_KEY_CONFIG 里那四条 keyed 路径自然产出「增 / 删 / 改别名」三种事件，无需新增比对逻辑。
            reduceFieldsToNameAndAlias(map.get("fields"));
            Object pathsObj = map.get("paths");
            if (pathsObj instanceof List) {
                for (Object pathItem : (List<?>) pathsObj) {
                    if (!(pathItem instanceof Map)) continue;
                    Map<String, Object> pathMap = (Map<String, Object>) pathItem;
                    reduceFieldsToNameAndAlias(pathMap.get("fields"));
                    reduceFieldsToNameAndAlias(pathMap.get("availableQueryField"));
                    reduceFieldsToNameAndAlias(pathMap.get("requiredQueryField"));
                }
            }
            // 移除 listtags 数组中每个元素的 id
            Object listtagsObj = map.get("listtags");
            if (listtagsObj instanceof List) {
                for (Object tagItem : (List<?>) listtagsObj) {
                    if (tagItem instanceof Map) ((Map<String, Object>) tagItem).remove("id");
                }
            }
            return map;
        } catch (Exception e) {
            log.warn("Failed to normalize ModulesDto for comparison", e);
            return null;
        }
    }

    /**
     * 把一个 {@code Field} 数组里的每个元素归约成只剩 {@link #FIELD_COMPARED_KEYS}（名与别名）。
     * 就地改，两侧各跑一次。别名为空的字段归约后只剩一个键，两侧不会互报差异 ——
     * {@code jsonEqual} 把空串与 null 视为相等，{@code COMPARISON_MAPPER} 又忽略 null。
     */
    @SuppressWarnings("unchecked")
    private static void reduceFieldsToNameAndAlias(Object fieldsObj) {
        if (!(fieldsObj instanceof List)) return;
        for (Object fieldItem : (List<?>) fieldsObj) {
            if (fieldItem instanceof Map) {
                ((Map<String, Object>) fieldItem).keySet().retainAll(FIELD_COMPARED_KEYS);
            }
        }
    }

    private List<FieldChange> getModuleChangedFields(Map<String, Object> fileMap, Map<String, Object> existingMap) {
        if (fileMap == null && existingMap == null) return Collections.emptyList();
        if (fileMap == null || existingMap == null) return Collections.singletonList(new FieldChange("*", existingMap, fileMap));
        List<FieldChange> changes = new ArrayList<>();
        Set<String> allKeys = new LinkedHashSet<>();
        allKeys.addAll(fileMap.keySet());
        allKeys.addAll(existingMap.keySet());
        for (String key : allKeys) {
            deepDiff(changes, key, existingMap.get(key), fileMap.get(key));
        }
        return changes;
    }

    /**
     * 通用递归 diff，三段式逻辑：
     *   ① JSON 归一化比较 → 相等直接 return（early-exit，避免不必要的递归）
     *   ② 收集这一层所有 key 及两侧的 value，合并成 pairs
     *   ③ 对每个 pair 递归调用自身
     *
     * 支持类型：
     *   - Map  → 以 key 为路径递归，路径格式 "parent.child"
     *   - List → 按路径配置表查找 keyField 做 keyed diff，
     *            配置表中不存在的路径则按下标，路径格式 "parent[keyVal]" 或 "parent[0]"
     *   - 叶子 → 直接记录 FieldChange
     *
     * 数组 key 配置表：路径中 [*] 匹配任意 keyed 段，显式声明各数组使用哪个字段作标识符。
     * 注意：_id 不可用作 key，跨环境导入后两侧 _id 不同。
     */
    private static final Map<String, String> ARRAY_KEY_CONFIG = Map.of(
            "fields",                        "field_name",
            "paths",                         "name",
            "paths[*].fields",               "field_name",
            "paths[*].availableQueryField",  "field_name",
            "paths[*].requiredQueryField",   "field_name"
    );

    @SuppressWarnings("unchecked")
    private void deepDiff(List<FieldChange> changes, String path, Object existing, Object file) {
        // ① JSON 归一化比较：相等则剪枝，不再往下递归
        if (jsonEqual(existing, file)) return;

        if (existing instanceof Map && file instanceof Map) {
            Map<String, Object> existingMap = (Map<String, Object>) existing;
            Map<String, Object> fileMap     = (Map<String, Object>) file;

            // ② 收集这一层所有 key → (existing值, file值) 的 pairs
            Map<String, Object[]> pairs = new LinkedHashMap<>();
            existingMap.forEach((k, v) -> pairs.computeIfAbsent(k, x -> new Object[2])[0] = v);
            fileMap.forEach((k, v)     -> pairs.computeIfAbsent(k, x -> new Object[2])[1] = v);

            // ③ 对每个 pair 递归
            pairs.forEach((k, pair) -> deepDiff(changes, path + "." + k, pair[0], pair[1]));

        } else if (existing instanceof List && file instanceof List) {
            List<Map<String, Object>> existingList = toMapList(existing);
            List<Map<String, Object>> fileList     = toMapList(file);
            String keyField = ARRAY_KEY_CONFIG.get(normalizePathForConfig(path));

            if (keyField != null) {
                // ② 收集 keyed pairs：以配置表指定的字段为标识符
                Map<String, Object[]> pairs = new LinkedHashMap<>();
                existingList.forEach(item -> {
                    Object k = item.get(keyField);
                    if (k != null) pairs.computeIfAbsent(k.toString(), x -> new Object[2])[0] = item;
                });
                fileList.forEach(item -> {
                    Object k = item.get(keyField);
                    if (k != null) pairs.computeIfAbsent(k.toString(), x -> new Object[2])[1] = item;
                });
                // ③ 对每个 pair 递归
                pairs.forEach((k, pair) -> deepDiff(changes, path + "[" + k + "]", pair[0], pair[1]));
            } else {
                // ② 按下标收集 pairs（该路径不在配置表中）
                List<?> existingL = (List<?>) existing;
                List<?> fileL     = (List<?>) file;
                int maxLen = Math.max(existingL.size(), fileL.size());
                // ③ 对每个下标递归
                for (int i = 0; i < maxLen; i++) {
                    deepDiff(changes, path + "[" + i + "]",
                            i < existingL.size() ? existingL.get(i) : null,
                            i < fileL.size()     ? fileL.get(i)     : null);
                }
            }
        } else {
            // 叶子节点（或两侧类型不同）：经过 ① 已确认不相等，直接记录
            changes.add(new FieldChange(path, existing, file));
        }
    }

    /**
     * 将实际运行路径（如 "paths.[customerQuery].fields"）归一化为配置表的 key
     * （如 "paths.[*].fields"），方法是把 "[具体值]" 替换为 "[*]"。
     */
    private String normalizePathForConfig(String path) {
        return path.replaceAll("\\[([^*\\]]+)]", "[*]");
    }

    /**
     * 用 COMPARISON_MAPPER 对两个值做 JSON 归一化序列化后比较。
     * COMPARISON_MAPPER 会忽略 null 字段、对 key 排序，消除序列化顺序差异导致的误判。
     * 序列化失败时返回 false（保守策略：继续往下对比，不漏报差异）。
     * 空字符串与 null 视为相等（导出时字符串字段可能为 "" 而 DB 侧为 null）。
     */
    private boolean jsonEqual(Object a, Object b) {
        Object normA = normalizeEmptyString(a);
        Object normB = normalizeEmptyString(b);
        if (normA == null && normB == null) return true;
        try {
            return Objects.equals(
                    COMPARISON_MAPPER.writeValueAsString(normA),
                    COMPARISON_MAPPER.writeValueAsString(normB));
        } catch (Exception e) {
            log.warn("deepDiff: JSON serialization failed for path comparison, falling back to structural diff", e);
            return false;
        }
    }

    /** 将空字符串归一化为 null，使空字符串与 null 在对比时视为相等 */
    private static Object normalizeEmptyString(Object v) {
        return (v instanceof String && ((String) v).isEmpty()) ? null : v;
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> toMapList(Object obj) {
        if (!(obj instanceof List)) return Collections.emptyList();
        List<Map<String, Object>> result = new ArrayList<>();
        for (Object item : (List<?>) obj) {
            if (item instanceof Map) result.add((Map<String, Object>) item);
        }
        return result;
    }

    private String extractNameFromJson(String json) {
        if (StringUtils.isBlank(json)) return null;
        try {
            Map<String, Object> map = JsonUtil.parseJsonUseJackson(json, new TypeReference<>() {});
            if (map != null && map.get("name") instanceof String name) {
                return name;
            }
        } catch (Exception ignored) {}
        return null;
    }

    /**
     * 导入用户/角色/权限数据（使用标准 DTO 服务层操作）。
     * 导入顺序：User → Role → RoleMapping
     * _id 保持恒等映射，userId/@SetOnInsert 字段由 upsert 机制自动保护（新建时写入，更新时不覆盖）。
     *
     * @param payloads 解析后的 tar 文件 payload（包含 Users.json、Roles.json 等 key）
     * @return exportedUserId → currentUserId 的映射（_id 保持不变，为恒等映射，供后续 Connection/Task user_id 替换使用）
     */
    public Map<String, String> importUserData(Map<String, List<TaskUpAndLoadDto>> payloads) {
        // exportedUserId → currentUserId（_id 已保留，映射为恒等）
        Map<String, String> userIdMap = new LinkedHashMap<>();

        // --- Step 1: 导入 User（按 _id upsert，accessCode 通过 @SetOnInsert 保护：新建时写入，更新时不覆盖）---
        List<TaskUpAndLoadDto> usersPayload = payloads.getOrDefault(GroupConstants.PAYLOAD_KEY_USERS,
                Collections.emptyList());
        int userCount = 0;
        for (TaskUpAndLoadDto item : usersPayload) {
            if (!GroupConstants.COLLECTION_USER.equals(item.getCollectionName()) || item.getJson() == null) continue;
            Map<String, Object> userMap = JsonUtil.parseJsonUseJackson(item.getJson(),
					new TypeReference<>() {
					});
            if (userMap == null) continue;
            String exportedId = (String) userMap.get("_id");
            if (StringUtils.isBlank(exportedId)) continue;

            try {
                // 先提取 password，再从 map 中移除，避免 UserDto（无 password 字段）反序列化报 UnrecognizedField
                Object passwordRaw = userMap.get("password");
                Map<String, Object> normalizedMap = normalizeIdKey(userMap);
                normalizedMap.remove("password");
                UserDto userDto = EXPORT_MAPPER.convertValue(normalizedMap, UserDto.class);
                ObjectId userOid = userDto.getId();
                if (userOid == null) continue;
                // 判断是否为新建用户（用于决定 accessCode 与 password 的写入）
                boolean isNewUser = userService.count(Query.query(Criteria.where("_id").is(userOid))) == 0;
                if (isNewUser) {
                    // 新建时生成 accessCode（@SetOnInsert 保证更新时不覆盖已有 accessCode）
                    userDto.setAccessCode(generateAccessCode());
                }
                userService.upsert(Query.query(Criteria.where("_id").is(userOid)), userDto);
                // password 仅对新建用户写入；已存在用户保留其原有密码，避免导入覆盖真实用户密码
                if (isNewUser && passwordRaw instanceof String && StringUtils.isNotBlank((String) passwordRaw)) {
                    userRepository.upsert(Query.query(Criteria.where("_id").is(userOid)),
                            new Update().set("password", passwordRaw));
                }
                userIdMap.put(exportedId, exportedId);
                userCount++;
            } catch (Exception e) {
                log.warn("Failed to import user with id={}: {}", exportedId, e.getMessage());
            }
        }

        // --- Step 2: 导入 Role（按 _id upsert；userEmail 为辅助字段，RoleEntity 无对应字段，convertToEntity 时自动丢弃）---
        Map<String, String> roleIdMap = new LinkedHashMap<>();
        List<TaskUpAndLoadDto> rolesPayload = payloads.getOrDefault(GroupConstants.PAYLOAD_KEY_ROLES,
                Collections.emptyList());
        for (TaskUpAndLoadDto item : rolesPayload) {
            if (!GroupConstants.COLLECTION_ROLE.equals(item.getCollectionName()) || item.getJson() == null) continue;
            Map<String, Object> roleMap = JsonUtil.parseJsonUseJackson(item.getJson(),
                    new TypeReference<Map<String, Object>>() {});
            if (roleMap == null) continue;
            String exportedRoleId = (String) roleMap.get("_id");
            if (StringUtils.isBlank(exportedRoleId)) continue;

            try {
                RoleDto roleDto = EXPORT_MAPPER.convertValue(normalizeIdKey(roleMap), RoleDto.class);
                ObjectId roleOid = roleDto.getId();
                if (roleOid == null) continue;
                roleService.upsert(Query.query(Criteria.where("_id").is(roleOid)), roleDto);
                roleIdMap.put(exportedRoleId, exportedRoleId);
            } catch (Exception e) {
                log.warn("Failed to import role id={}: {}", exportedRoleId, e.getMessage());
            }
        }

        // --- Step 3: 导入 RoleMapping（按 _id upsert；兼容旧格式 roleId: {$oid: "hex"}）---
        List<TaskUpAndLoadDto> rmPayload = payloads.getOrDefault(GroupConstants.PAYLOAD_KEY_ROLE_MAPPINGS,
                Collections.emptyList());
        int roleMappingCount = 0;
        for (TaskUpAndLoadDto item : rmPayload) {
            if (!GroupConstants.COLLECTION_ROLE_MAPPING.equals(item.getCollectionName()) || item.getJson() == null) continue;
            Map<String, Object> rmMap = JsonUtil.parseJsonUseJackson(item.getJson(),
					new TypeReference<>() {
					});
            if (rmMap == null) continue;
            String exportedRmId = (String) rmMap.get("_id");
            if (StringUtils.isBlank(exportedRmId)) continue;

            try {
                Map<String, Object> normalized = normalizeIdKey(rmMap);
                // 兼容旧格式：roleId 可能是 {"$oid": "hex"}，统一转为 hex string 供 ObjectIdDeserialize 处理
                Object roleIdRaw = normalized.get("roleId");
                if (roleIdRaw instanceof Map) {
                    Object oid = ((Map<?, ?>) roleIdRaw).get("$oid");
                    if (oid != null) normalized.put("roleId", oid.toString());
                }
                RoleMappingDto rmDto = EXPORT_MAPPER.convertValue(normalized, RoleMappingDto.class);
                ObjectId rmOid = rmDto.getId();
                if (rmOid == null || rmDto.getRoleId() == null) continue;
                roleMappingService.upsert(Query.query(Criteria.where("_id").is(rmOid)), rmDto);
                roleMappingCount++;
            } catch (Exception e) {
                log.warn("Failed to import roleMapping id={}: {}", exportedRmId, e.getMessage());
            }
        }

        log.info("User data import completed: users={}, roles={}, roleMappings={}, userIdMapSize={}",
                userCount, roleIdMap.size(), roleMappingCount, userIdMap.size());
        return userIdMap;
    }

    /**
     * 将 DTO 序列化为导出 Map，统一按 BASE_DTO_VOLATILE_FIELDS 剔除字段，并将 "id" 重命名为 "_id"。
     *
     * @param dto              要序列化的 DTO
     * @param extraExcludeFields 实体级额外排除字段（如 User 的 accessCode），可为 null
     */
    private Map<String, Object> dtoToExportMap(BaseDto dto, Set<String> extraExcludeFields) {
        Map<String, Object> map = EXPORT_MAPPER.convertValue(dto,
                new TypeReference<LinkedHashMap<String, Object>>() {});
        // 将 "id"（hex string）重命名为 "_id"，BASE_DTO_VOLATILE_FIELDS 中的 "id" 在此已被 remove，不影响 "_id"
        Object idValue = map.remove("id");
        if (idValue != null) {
            map.put("_id", idValue);
        }
        BASE_DTO_VOLATILE_FIELDS.forEach(map::remove);
        if (extraExcludeFields != null) {
            extraExcludeFields.forEach(map::remove);
        }
        map.entrySet().removeIf(e -> e.getValue() == null);
        return map;
    }

    /**
     * 从 User 实体中提取 userId → password 映射，供导出时补充 password 字段使用。
     * BaseService.findAll 在 DTO 转换时会主动剔除 password，因此需要直接查询实体。
     */
    private Map<String, String> buildUserPasswordMap(List<ObjectId> userObjectIds) {
        try {
            return userRepository.findAll(Query.query(Criteria.where("_id").in(userObjectIds)))
                    .stream()
                    .filter(u -> u.getId() != null && StringUtils.isNotBlank(u.getPassword()))
                    .collect(Collectors.toMap(u -> u.getId().toHexString(), User::getPassword));
        } catch (Exception e) {
            log.warn("Failed to fetch user passwords for export", e);
            return Collections.emptyMap();
        }
    }

    /**
     * 将 import 文件中的 Map（含 "_id" key）转换为 DTO 可反序列化的 Map（"_id" → "id"）。
     */
    private Map<String, Object> normalizeIdKey(Map<String, Object> map) {
        Map<String, Object> result = new LinkedHashMap<>(map);
        Object idVal = result.remove("_id");
        if (idVal != null) {
            result.put("id", idVal);
        }
        return result;
    }

    /**
     * 生成 accessCode：32 位随机十六进制字符串。
     * accessCode 用于 PDK 连接器注册等鉴权场景，必须使用 SecureRandom，避免 Math.random() 这类弱 PRNG (S2245)。
     */
    private String generateAccessCode() {
        byte[] bytes = new byte[16];
        SECURE_RANDOM.nextBytes(bytes);
        StringBuilder sb = new StringBuilder(32);
        for (byte b : bytes) {
            sb.append(String.format("%02x", b & 0xff));
        }
        return sb.toString();
    }


    /**
     * 将 userId 映射应用到 resourceMapsByType 中所有已解析的 BaseDto 对象，
     * 将导出时的旧 user_id 替换为当前环境中的正确 user_id。
     */
    private void applyUserIdMappingToResources(Map<ResourceType, Map<String, ?>> resourceMapsByType,
            Map<String, String> userIdMap) {
        if (MapUtils.isEmpty(userIdMap)) return;
        resourceMapsByType.values().forEach(resourceMap ->
            resourceMap.values().forEach(dto -> {
                if (dto instanceof BaseDto) {
                    String oldUserId = ((BaseDto) dto).getUserId();
                    if (StringUtils.isNotBlank(oldUserId)) {
                        String newUserId = userIdMap.get(oldUserId);
                        if (StringUtils.isNotBlank(newUserId)) {
                            ((BaseDto) dto).setUserId(newUserId);
                        }
                    }
                }
            })
        );
    }

    /**
     * Execute the actual import process asynchronously.
     */
    @Async
    public void executeImportAsync(Map<String, List<TaskUpAndLoadDto>> payloads, UserDetail user,
            ImportModeEnum importMode, String fileName, ObjectId recordId) {
        log.info("Async import started, recordId={}, fileName={}", recordId, fileName);

        // Stage 0: 优先导入用户/角色/权限信息，并获取 userId 映射
        Map<String, String> userIdMap = Collections.emptyMap();
        if (payloads.containsKey(GroupConstants.PAYLOAD_KEY_USERS)) {
            log.info("Stage 0: Start importing user/role/permission data");
            try {
                userIdMap = importUserData(payloads);
                log.info("Stage 0: User data import completed, userIdMapSize={}", userIdMap.size());
            } catch (Exception e) {
                log.warn("Stage 0: User data import failed, continuing without user mapping: {}", e.getMessage());
                userIdMap = Collections.emptyMap();
            }
        }
        final Map<String, String> finalUserIdMap = userIdMap;

        List<TaskUpAndLoadDto> groupPayload = payloads.getOrDefault("GroupInfo.json", Collections.emptyList());

        // 使用资源处理器收集各种资源
        Map<ResourceType, Map<String, ?>> resourceMapsByType = new LinkedHashMap<>();
        Map<ResourceType, List<MetadataInstancesDto>> metadataByType = new LinkedHashMap<>();

        for (ResourceType type : ResourceType.values()) {
            ResourceHandler handler = resourceHandlerRegistry.getHandler(type);
            if (handler != null) {
                String filename = ResourceType.getResourceName(type.name());
                List<TaskUpAndLoadDto> payload = payloads.getOrDefault(filename, Collections.emptyList());
                Map<String, Object> resourceMap = new LinkedHashMap<>();
                List<MetadataInstancesDto> metadata = new ArrayList<>();
                handler.collectPayload(payload, resourceMap, metadata);
                resourceMapsByType.put(type, resourceMap);
                metadataByType.put(type, metadata);
                handler.collectPayloadRelatedResources(payloads, resourceMapsByType, metadataByType,user);
            }
        }

        // 将用户 ID 映射应用到所有已解析的资源（Connection、Task、Module、InspectTask）
        if (!finalUserIdMap.isEmpty()) {
            applyUserIdMappingToResources(resourceMapsByType, finalUserIdMap);
        }

        List<GroupInfoDto> groupInfos = new ArrayList<>();
        collectGroupInfoPayload(groupPayload, groupInfos);
        Map<String, DataSourceConnectionDto> connections = (Map<String, DataSourceConnectionDto>) resourceMapsByType
                .getOrDefault(ResourceType.CONNECTION, Collections.emptyMap());
        try{
            batchUpChecker.checkDataSourceConnection(connections.values().stream().toList(), user,false);
        } catch (Exception e) {
            updateRecordStatus(recordId, GroupInfoRecordDto.STATUS_FAILED, ExceptionUtils.getMessage(e), null, user);
            throw new RuntimeException(e);
        }
        List<GroupInfoRecordDetail> details = new ArrayList<>();
        try {
            details = buildImportRecordDetails(groupInfos, resourceMapsByType);
            // Calculate total resource count for progress tracking
            int connectionCount = ((Map<?, ?>) resourceMapsByType.getOrDefault(ResourceType.CONNECTION,
                    Collections.emptyMap())).size();
            int taskCount = ((Map<?, ?>) resourceMapsByType.getOrDefault(ResourceType.MIGRATE_TASK,
                    Collections.emptyMap())).size()
                    + ((Map<?, ?>) resourceMapsByType.getOrDefault(ResourceType.SYNC_TASK, Collections.emptyMap()))
                            .size()
                    + ((Map<?, ?>) resourceMapsByType.getOrDefault(ResourceType.SHARE_CACHE, Collections.emptyMap()))
                            .size();
            int inspectCount = ((Map<?, ?>) resourceMapsByType.getOrDefault(ResourceType.INSPECT_TASK,
                    Collections.emptyMap())).size();
            int moduleCount = ((Map<?, ?>) resourceMapsByType.getOrDefault(ResourceType.MODULE, Collections.emptyMap()))
                    .size();
            int groupCount = groupInfos.size();
            int totalResources = connectionCount + taskCount + inspectCount + moduleCount + groupCount;
            int importedResources = 0;

            // Update progress after initialization
            updateImportProgress(recordId, calculateProgress(importedResources, totalResources), details, user);

            // Stage 1: Import connections
            Map<String, DataSourceConnectionDto> conMap = new HashMap<>();
            Map<String, String> taskIdMap = new HashMap<>();
            Map<String, String> nodeIdMap = new HashMap<>();
            Map<String, String> tagMap = new HashMap<>();
            Map<String,MetadataDefinitionDto> metadataDefinitionDtoMap = (Map<String,MetadataDefinitionDto>) resourceMapsByType
                    .getOrDefault(ResourceType.METADATA_DEFINITION,Collections.emptyMap());
            tagMap = metadataDefinitionService.batchImport(new ArrayList<>(metadataDefinitionDtoMap.values()), user);
            checkTags(resourceMapsByType,tagMap);
            log.info("Stage 1: Start importing connection resources");
            // Inject vault secrets before importing connections
            Map<String, String> vaultSecrets = parseVaultSecrets(payloads);
            if (!vaultSecrets.isEmpty()) {
                log.info("Vault secrets found, injecting into {} connections", connections.size());
                injectVaultSecrets(connections, vaultSecrets, user);
            }
            // 同上：无条件保护，缺 vault 时才是真正会把目标凭据抹空的那条路（[ADR-0034] D5）；
            // 保留清单挂到 details 里已有的连接行上，随下一次 updateImportProgress 落库（D7）
            Map<String, String> keptDatabaseAndSchema = new LinkedHashMap<>();
            reportPreservedSecrets(details,
                    preserveExistingSecrets(payloads, connections, user, vaultSecrets, keptDatabaseAndSchema),
                    connections);
            reportKeptDatabaseAndSchema(details, keptDatabaseAndSchema, connections);
            List<MetadataInstancesDto> connectionMetadata = metadataByType
                    .getOrDefault(ResourceType.CONNECTION, Collections.emptyList());
            refreshImportLastUpdate(connections.values(), connectionMetadata);
            conMap = dataSourceService.batchImport(new ArrayList<>(connections.values()), user, importMode);
            metadataInstancesService.batchImport(connectionMetadata, user, conMap, new HashMap<>(),
                    new HashMap<>());
            log.info("Connection resources import completed, connectionCount={}, metadataCount={}",
                    connections.size(), connectionMetadata.size());
            importedResources += connectionCount;
            updateImportProgress(recordId, calculateProgress(importedResources, totalResources), details, user);

            // Stage 2: Import tasks (MIGRATE_TASK, SYNC_TASK, SHARE_CACHE)
            log.info("Stage 2: Start importing task resources");
            List<TaskDto> allTasks = new ArrayList<>();
            Map<String, TaskDto> migrateTasks = (Map<String, TaskDto>) resourceMapsByType
                    .getOrDefault(ResourceType.MIGRATE_TASK, Collections.emptyMap());
            Map<String, TaskDto> syncTasks = (Map<String, TaskDto>) resourceMapsByType
                    .getOrDefault(ResourceType.SYNC_TASK, Collections.emptyMap());
            Map<String, TaskDto> shareCacheTasks = (Map<String, TaskDto>) resourceMapsByType
                    .getOrDefault(ResourceType.SHARE_CACHE, Collections.emptyMap());
            allTasks.addAll(migrateTasks.values());
            allTasks.addAll(syncTasks.values());
            allTasks.addAll(shareCacheTasks.values());
            Map<String,Object> taskImportResult;
            Map<String,Object> moduleImportResult;
            if (CollectionUtils.isNotEmpty(allTasks)) {
                List<String> resetTaskList = collectResetTaskList(groupInfos);
                refreshBaseDtoLastUpdate(allTasks);
                taskImportResult = taskService.batchImport(allTasks, user, importMode, new ArrayList<>(), conMap, taskIdMap,
                        nodeIdMap, resetTaskList);
                List<MetadataInstancesDto> allTaskMetadata = new ArrayList<>();
                allTaskMetadata
                        .addAll(metadataByType.getOrDefault(ResourceType.MIGRATE_TASK, Collections.emptyList()));
                allTaskMetadata
                        .addAll(metadataByType.getOrDefault(ResourceType.SYNC_TASK, Collections.emptyList()));
                allTaskMetadata
                        .addAll(metadataByType.getOrDefault(ResourceType.SHARE_CACHE, Collections.emptyList()));
                refreshMetadataLastUpdate(allTaskMetadata);
                metadataInstancesService.batchImport(allTaskMetadata, user, conMap, taskIdMap, nodeIdMap);
                log.info("Task resources import completed, taskCount={}, metadataCount={}",
                        allTasks.size(), allTaskMetadata.size());
            } else {
                taskImportResult = null;
            }
            importedResources += taskCount;
            updateImportProgress(recordId, calculateProgress(importedResources, totalResources), details, user);

            // Stage 3: Import inspect tasks
            Map<String, InspectDto> inspectTasks = (Map<String, InspectDto>) resourceMapsByType
                    .getOrDefault(ResourceType.INSPECT_TASK, Collections.emptyMap());
            if (MapUtils.isNotEmpty(inspectTasks)) {
                refreshBaseDtoLastUpdate(inspectTasks.values());
                Map<String, String> taskIdToNameMap = buildTaskIdToNameMap(migrateTasks, syncTasks);
                inspectService.importTaskByGroup(new ArrayList<>(inspectTasks.values()), taskIdMap, taskIdToNameMap, conMap, user);
                log.info("Inspect tasks import completed, inspectTaskCount={}", inspectTasks.size());
            }
            importedResources += inspectCount;
            updateImportProgress(recordId, calculateProgress(importedResources, totalResources), details, user);

            // Stage 4: Import modules
            Map<String, ModulesDto> modules = (Map<String, ModulesDto>) resourceMapsByType
                    .getOrDefault(ResourceType.MODULE, Collections.emptyMap());
            if (MapUtils.isNotEmpty(modules)) {
                refreshModuleLastUpdate(modules.values());
                List<ModulesDto> importedModules = new ArrayList<>(modules.values());
                moduleImportResult = modulesService.batchImport(importedModules, user, importMode, conMap, null);
                refreshMetadataLastUpdate(metadataByType.getOrDefault(ResourceType.MODULE, Collections.emptyList()));
                metadataInstancesService.batchImport(
                        metadataByType.getOrDefault(ResourceType.MODULE, Collections.emptyList()),
                        user, conMap, null, null);
                // TAP-12057 · P3-1：整包导入腿（CICD 部署走这条），与 executeImportApisStandaloneAsync 同一时序
                servingIndexLandingService.landAfterImport(importedModules, conMap, user);
            } else {
                moduleImportResult = null;
            }
            importedResources += moduleCount;
            updateImportProgress(recordId, calculateProgress(importedResources, totalResources), details, user);

            // Stage 5: Save group information
            log.info("Stage 5: Start saving group information");
            if (CollectionUtils.isNotEmpty(groupInfos)) {
                List<GroupInfoRecordDetail> finalDetails = details;
                groupInfos.forEach(groupInfo -> {
                    GroupInfoRecordDetail groupInfoRecordDetail = groupInfo.getId() == null ? null
                            : finalDetails.stream()
                                    .filter(d -> groupInfo.getId().toHexString().equals(d.getGroupId()))
                                    .findFirst().orElse(null);
                    // 保留导出文件中的原始 userId，upsert 后恢复
                    String originalUserId = groupInfo.getUserId();
                    // 映射 userId（如果 userIdMap 存在映射）
                    if (StringUtils.isNotBlank(originalUserId) && !finalUserIdMap.isEmpty()) {
                        String mappedUserId = finalUserIdMap.get(originalUserId);
                        if (StringUtils.isNotBlank(mappedUserId)) {
                            originalUserId = mappedUserId;
                        }
                    }
                    groupInfo.setCreateUser(null);
                    groupInfo.setCustomId(null);
                    groupInfo.setLastUpdBy(null);
                    groupInfo.setUserId(null);
                    groupInfo.setResourceItemList(mapResourceItems(groupInfo.getResourceItemList(), taskIdMap, groupInfoRecordDetail, moduleImportResult, taskImportResult));
                    if (groupInfo.getId() == null) {
                        log.warn("GroupInfo has no _id, skip import: name={}", groupInfo.getName());
                        return;
                    }
                    upsertByWhere(Where.where("_id", groupInfo.getId().toHexString()), groupInfo, user);
                    // upsert 中 @SetOnInsert + applyUserDetail 会把 userId 设为 admin，
                    // 需要额外 update 恢复为导出文件中的原始值
                    if (StringUtils.isNotBlank(originalUserId)) {
                        updateById(groupInfo.getId(), Update.update("user_id", originalUserId), user);
                    }
                });
            }
            importedResources += groupCount;
            updateRecordStatus(recordId, GroupInfoRecordDto.STATUS_COMPLETED, null, details, user);
            log.info("Async import completed successfully, recordId={}, fileName={}, groupCount={}",
                    recordId, fileName, groupInfos.size());
        } catch (Exception e) {
            updateRecordStatus(recordId, GroupInfoRecordDto.STATUS_FAILED, ExceptionUtils.getStackTrace(e), details, user);
            log.error("Async import failed, recordId={}, fileName={}, error={}",
                    recordId, fileName, ThrowableUtils.getStackTraceByPn(e));
        }
    }

    /**
     * 解析独立上传的 vault MultipartFile，返回 secret_name -> secret_value 映射。
     */
    private Map<String, String> parseVaultFile(MultipartFile vaultFile) throws IOException {
        if (vaultFile == null || vaultFile.isEmpty()) {
            return Collections.emptyMap();
        }
        String json = new String(vaultFile.getBytes(), StandardCharsets.UTF_8);
        if (StringUtils.isBlank(json)) {
            return Collections.emptyMap();
        }
        Map<String, String> secrets = JsonUtil.parseJsonUseJackson(json, new TypeReference<Map<String, String>>() {});
        return secrets != null ? secrets : Collections.emptyMap();
    }

    private void refreshImportLastUpdate(Collection<DataSourceConnectionDto> connections,
            Collection<MetadataInstancesDto> metadataInstances) {
        long currentTime = System.currentTimeMillis();
        if (CollectionUtils.isNotEmpty(connections)) {
            connections.stream().filter(Objects::nonNull).forEach(connection -> connection.setLastUpdate(currentTime));
        }
        refreshMetadataLastUpdate(metadataInstances, currentTime);
    }

    private void refreshMetadataLastUpdate(Collection<MetadataInstancesDto> metadataInstances) {
        refreshMetadataLastUpdate(metadataInstances, System.currentTimeMillis());
    }

    private void refreshMetadataLastUpdate(Collection<MetadataInstancesDto> metadataInstances, long currentTime) {
        if (CollectionUtils.isEmpty(metadataInstances)) {
            return;
        }
        metadataInstances.stream().filter(Objects::nonNull).forEach(metadata -> metadata.setLastUpdate(currentTime));
    }

    private void refreshBaseDtoLastUpdate(Collection<? extends BaseDto> dtos) {
        refreshBaseDtoLastUpdate(dtos, System.currentTimeMillis());
    }

    private void refreshBaseDtoLastUpdate(Collection<? extends BaseDto> dtos, long currentTime) {
        if (CollectionUtils.isEmpty(dtos)) {
            return;
        }
        dtos.stream().filter(Objects::nonNull).forEach(dto -> dto.setLastUpdAt(new Date(currentTime)));
    }

    private void refreshModuleLastUpdate(Collection<ModulesDto> modules) {
        long currentTime = System.currentTimeMillis();
        refreshBaseDtoLastUpdate(modules, currentTime);
        if (CollectionUtils.isEmpty(modules)) {
            return;
        }
        modules.stream().filter(Objects::nonNull).forEach(module -> module.setLast_updated(new Date(currentTime)));
    }

    /**
     * 从 payloads 中解析 vault.json，返回 secret_name -> secret_value 映射。
     * vault key 格式：{connectionName}_{fieldSuffix}，e.g. LIS_QMH_pg_HKPMI_host
     */
    private Map<String, String> parseVaultSecrets(Map<String, List<TaskUpAndLoadDto>> payloads) {
        List<TaskUpAndLoadDto> vaultPayload = payloads.getOrDefault(GroupConstants.VAULT_FILE, Collections.emptyList());
        if (CollectionUtils.isEmpty(vaultPayload)) {
            return Collections.emptyMap();
        }
        String json = vaultPayload.get(0).getJson();
        if (StringUtils.isBlank(json)) {
            return Collections.emptyMap();
        }
        Map<String, String> secrets = JsonUtil.parseJsonUseJackson(json, new TypeReference<Map<String, String>>() {});
        return secrets != null ? secrets : Collections.emptyMap();
    }

    /**
     * 本次导入的包是否已脱敏（[ADR-0034] D3/D4）——**导入侧是否信任包里空值的唯一判据**，别处不许再算一遍。
     *
     * 脱敏包里的空值是抹出来的洞，保真包里的空值是用户真实配置；两者在包里长得一模一样，
     * 不可由内容推断（"真的没配 uri" 与 "uri 被抹空" 的连接文档完全相同），只能靠包自带的标记。
     *
     * 缺文件 / 空内容 / 读不懂 / 没有这一位，一律按**脱敏包**处理：历史包事实上都是脱敏的，
     * 这个默认与真相一致，老包因此自动获得 D5 的保护；反过来把老包当保真包，就会信任包里的
     * 空值——正好复现 ADR-0034 要修的那个 bug（实撞：uri is blank）。
     */
    boolean packageSecretsMasked(Map<String, List<TaskUpAndLoadDto>> payloads) {
        if (payloads == null) {
            return true;
        }
        List<TaskUpAndLoadDto> manifest = payloads.getOrDefault(
                GroupConstants.PACKAGE_MANIFEST_FILE, Collections.emptyList());
        if (CollectionUtils.isEmpty(manifest) || StringUtils.isBlank(manifest.get(0).getJson())) {
            return true;
        }
        try {
            Map<String, Object> parsed = JsonUtil.parseJsonUseJackson(
                    manifest.get(0).getJson(), new TypeReference<Map<String, Object>>() {});
            // 只有**显式** false 才算保真包：读到别的（缺这一位、类型不对）都退回保守的一侧
            return parsed == null
                    || !Boolean.FALSE.equals(parsed.get(GroupConstants.MANIFEST_KEY_SECRETS_MASKED));
        } catch (Exception e) {
            log.warn("Import: unreadable package manifest, treating the package as masked: {}", e.getMessage());
            return true;
        }
    }

    /**
     * 导入侧保护：包内敏感字段缺值时，改用目标环境已有的值（[ADR-0034] D5/D6）。
     *
     * 必须排在 {@link #injectVaultSecrets} **之后**——vault 提供了值就不算缺，那是用户
     * 明确要写入的新凭据。到这一步仍为空的，只可能是脱敏抹出来的洞：导出会无条件清空
     * 敏感字段，而 GROUP_IMPORT 落库是整文档覆盖，两者叠加就把目标环境已有的
     * uri/password 覆盖成空，且导入照常报成功（实撞：uri is blank）。
     *
     * 与 importMode 无关：REPLACE 要替换的是用户配置的内容，不是脱敏留下的空洞。
     *
     * @return 连接 id → 被保留的 config 路径；交给 {@link #reportPreservedSecrets} 写进导入报告——D7 要求绝不静默
     */
    Map<String, List<String>> preserveExistingSecrets(Map<String, List<TaskUpAndLoadDto>> payloads,
            Map<String, DataSourceConnectionDto> connections, UserDetail user) {
        return preserveExistingSecrets(payloads, connections, user, null, null);
    }

    /**
     * @param vaultSecrets      格式 3 的库名保留要重新判定「DSN 有没有写库名」，得看得见 vault
     * @param keptDatabaseAndSchema 出参：连接 id → 被保留下来的字段描述（库名 / schema / 两者），
     *                          交给 {@link #reportKeptDatabaseAndSchema}
     */
    Map<String, List<String>> preserveExistingSecrets(Map<String, List<TaskUpAndLoadDto>> payloads,
            Map<String, DataSourceConnectionDto> connections, UserDetail user,
            Map<String, String> vaultSecrets, Map<String, String> keptDatabaseAndSchema) {
        Map<String, List<String>> preserved = new LinkedHashMap<>();
        if (connections == null || connections.isEmpty()) {
            return preserved;
        }
        // 保真包：包里的空缺就是用户的真实配置，照写。拿目标旧值回填会让用户永远删不掉一个
        // 配置项，而且同样是「以为更新了其实没有」——D7 要防的正是这个。
        //
        // ⚠ 它**只**关掉「缺值回填」这一半。格式 3 的库名保留不归它管：那不是缺值——包里
        // 那个库名是实打实的**源环境**值（database_name 不在 SENSITIVE_API_KEYS 里，导出
        // 根本不抹它），而 DSN 分支只在操作者真的配了 {CONN}_DSN 时才走，那时格式 3 的
        // 语义压过打包模式（[ADR-0036] D10 第二行）。
        boolean restoreMissing = packageSecretsMasked(payloads);
        for (DataSourceConnectionDto conn : connections.values()) {
            if (conn == null || conn.getId() == null) {
                continue;   // 新连接，目标环境没有可保留的既有值
            }
            // 投影必须同时带上 config 与顶层镜像字段——导出把两处一起抹了，这里就得能看见两处。
            // database_name / database_owner 额外带上：它们不是镜像密钥字段，但格式 3 的库名与
            // schema 保留要读目标那份。⚠ 漏掉任一个，对应的保留会静默失效——顶层取到 null，
            // 而 config 那份在 schema BFS 落空时也没有落点，两头都空却不报错。
            String[] projection = Stream.concat(Stream.of("config", "encryptConfig", "database_name", "database_owner"),
                    ResourceHandler.MIRRORED_SECRET_FIELDS.stream()).toArray(String[]::new);
            DataSourceConnectionDto existing = dataSourceService.findById(conn.getId(), projection);
            if (existing == null) {
                continue;
            }
            DataSourceDefinitionDto definition =
                    dataSourceDefinitionService.findByPdkHash(conn.getPdkHash(), Integer.MAX_VALUE, user);

            String kept = ResourceHandler.restoreDatabaseAndSchemaWhenDsnOmitsThem(
                    conn, existing, definition, vaultSecrets);
            if (kept != null && keptDatabaseAndSchema != null) {
                keptDatabaseAndSchema.put(conn.getId().toHexString(), kept);
            }

            List<String> paths = restoreMissing
                    ? ResourceHandler.restoreMissingSecretsFromExisting(conn, existing, definition)
                    : Collections.emptyList();
            if (paths.isEmpty()) {
                continue;
            }
            preserved.put(conn.getId().toHexString(), paths);
            log.warn("Import: package omits secret field(s) for connection '{}', kept the target environment's existing value(s): {}",
                    conn.getName(), paths);
        }
        return preserved;
    }

    /** 导入报告里那句「这些字段沿用了目标既有值」的正文——单点定义，两条导入路径同一措辞。 */
    static String preservedSecretsMessage(List<String> paths) {
        return "Kept the target environment's existing value for secret field(s) missing in the package: "
                + String.join(", ", paths);
    }

    /**
     * 把 {@link #preserveExistingSecrets} 的结果写进导入报告（[ADR-0034] D7「绝不静默」）。
     *
     * 只落在 WARN 日志上不算显形——用户翻不到日志，就分不清「凭据已更新」和「沿用了旧的」，
     * 于是修好了数据破坏、换来一个更隐蔽的「以为更新了其实没有」。
     *
     * 报告里已有该连接的行就直接挂消息（整组导入这条路），一行都没有就补一行
     * （拆分导入 {@code executeImportConnectionsAsync} 整份 details 本来就是空的）。
     * 不改写 {@code action}：连接确实导入了，只是部分字段沿用旧值，改成 SKIPPED 会是误报。
     */
    void reportPreservedSecrets(List<GroupInfoRecordDetail> details,
            Map<String, List<String>> preservedByConnectionId,
            Map<String, DataSourceConnectionDto> connections) {
        if (details == null || MapUtils.isEmpty(preservedByConnectionId)) {
            return;
        }
        Set<String> attached = new HashSet<>();
        for (GroupInfoRecordDetail detail : details) {
            if (detail == null || CollectionUtils.isEmpty(detail.getRecordDetails())) {
                continue;
            }
            for (GroupInfoRecordDetail.RecordDetail row : detail.getRecordDetails()) {
                if (row == null || ResourceType.CONNECTION != row.getResourceType()) {
                    continue;
                }
                List<String> paths = preservedByConnectionId.get(row.getResourceId());
                if (CollectionUtils.isEmpty(paths)) {
                    continue;
                }
                String message = preservedSecretsMessage(paths);
                row.setMessage(StringUtils.isBlank(row.getMessage()) ? message : row.getMessage() + " | " + message);
                attached.add(row.getResourceId());
            }
        }
        List<GroupInfoRecordDetail.RecordDetail> added = new ArrayList<>();
        for (Map.Entry<String, List<String>> entry : preservedByConnectionId.entrySet()) {
            if (attached.contains(entry.getKey())) {
                continue;
            }
            GroupInfoRecordDetail.RecordDetail row = new GroupInfoRecordDetail.RecordDetail();
            row.setResourceType(ResourceType.CONNECTION);
            row.setResourceId(entry.getKey());
            row.setResourceName(resolveConnectionName(connections, entry.getKey()));
            row.setAction(GroupInfoRecordDetail.RecordAction.IMPORTED);
            row.setMessage(preservedSecretsMessage(entry.getValue()));
            added.add(row);
        }
        if (!added.isEmpty()) {
            GroupInfoRecordDetail detail = new GroupInfoRecordDetail();
            detail.setMessage("Some secret fields were kept from the target environment");
            detail.getRecordDetails().addAll(added);
            details.add(detail);
        }
    }

    /** 库名 / schema 保留的报告文案——**刻意不复用** {@link #preservedSecretsMessage}：那句说的是
     * 「包里缺了敏感字段」，而库名和 schema 既不敏感也不缺，包里带着的是源环境那个值。用错句子比不报更坏。
     *
     * <p>{@code kept} 是调用方拼好的描述（{@code database name 'orders'}、{@code schema 'app'}，
     * 或两者逗号相连），句子本身对两种字段都要成立——所以主语不写死成「database name」。 */
    static String keptDatabaseOrSchemaMessage(String kept) {
        return "Kept the target environment's existing " + kept
                + ", because the DSN did not carry that value; the one shipped in the package was not used.";
    }

    /**
     * 把格式 3 的库名保留写进导入报告（[ADR-0034] D7「绝不静默」）。
     *
     * 与 {@link #reportPreservedSecrets} 同形：报告里已有该连接的行就挂消息，没有就补一行。
     * 分成两个方法而不是合并，是因为两者的**原因**不同——一个是脱敏留下的洞，一个是
     * DSN 没写库名——合并就只能给出一句对其中一半不成立的话。
     */
    void reportKeptDatabaseAndSchema(List<GroupInfoRecordDetail> details,
            Map<String, String> keptByConnectionId,
            Map<String, DataSourceConnectionDto> connections) {
        if (details == null || MapUtils.isEmpty(keptByConnectionId)) {
            return;
        }
        Set<String> attached = new HashSet<>();
        for (GroupInfoRecordDetail detail : details) {
            if (detail == null || CollectionUtils.isEmpty(detail.getRecordDetails())) {
                continue;
            }
            for (GroupInfoRecordDetail.RecordDetail row : detail.getRecordDetails()) {
                if (row == null || ResourceType.CONNECTION != row.getResourceType()) {
                    continue;
                }
                String kept = keptByConnectionId.get(row.getResourceId());
                if (StringUtils.isBlank(kept)) {
                    continue;
                }
                String message = keptDatabaseOrSchemaMessage(kept);
                row.setMessage(StringUtils.isBlank(row.getMessage()) ? message : row.getMessage() + " | " + message);
                attached.add(row.getResourceId());
            }
        }
        List<GroupInfoRecordDetail.RecordDetail> added = new ArrayList<>();
        for (Map.Entry<String, String> entry : keptByConnectionId.entrySet()) {
            if (attached.contains(entry.getKey())) {
                continue;
            }
            GroupInfoRecordDetail.RecordDetail row = new GroupInfoRecordDetail.RecordDetail();
            row.setResourceType(ResourceType.CONNECTION);
            row.setResourceId(entry.getKey());
            row.setResourceName(resolveConnectionName(connections, entry.getKey()));
            row.setAction(GroupInfoRecordDetail.RecordAction.IMPORTED);
            row.setMessage(keptDatabaseOrSchemaMessage(entry.getValue()));
            added.add(row);
        }
        if (!added.isEmpty()) {
            GroupInfoRecordDetail detail = new GroupInfoRecordDetail();
            detail.setMessage("Some connections kept the target environment's database name or schema");
            detail.getRecordDetails().addAll(added);
            details.add(detail);
        }
    }

    /** 按 id 取连接名——报告行给人看的是名字，不是 ObjectId。 */
    private static String resolveConnectionName(Map<String, DataSourceConnectionDto> connections, String connectionId) {
        if (connections == null) {
            return null;
        }
        for (DataSourceConnectionDto conn : connections.values()) {
            if (conn != null && conn.getId() != null && conn.getId().toHexString().equals(connectionId)) {
                return conn.getName();
            }
        }
        return null;
    }

    /**
     * 将 vault 敏感信息注入连接 config，替换导出时已脱敏的字段。
     */
    private void injectVaultSecrets(Map<String, DataSourceConnectionDto> connections,
            Map<String, String> vaultSecrets, UserDetail user) {
        // 批量查 definition，与本文件 diff 路径（:1559-1566）同一写法：原来是每条连接一次
        // findByPdkHash，一次导入 N 条连接就是 N 次往返。
        // ⚠ pdkHash == null 的连接必须**过滤出查询集合、但仍然照常注入**：逐条版把 null
        // 直接传进 findByPdkHash（拿回 null），批量版若不过滤会把 null 塞进 IN 查询。
        // 两者对外行为必须逐字相同——definition 为 null、走无 schema 的 fallback 分支。
        Set<String> pdkHashes = new HashSet<>();
        connections.values().forEach(c -> {
            if (c.getPdkHash() != null) pdkHashes.add(c.getPdkHash());
        });
        // ⚠ 合并函数不能是 (a, b) -> a：被替换掉的 findByPdkHash 是
        // `Sort.by("pdkAPIBuildNumber").descending()` + findOne，即**确定性地取 build number
        // 最高的那份**，而 findByPdkHashList 是无序 findAll。同一个 pdkHash 确实会有多份文档
        // （PkdSourceService 的 upsert 键含 pdkAPIBuildNumber，集合上那条
        // pdkHash_1_pdkAPIBuildNumber_1 索引就是为它建的）；取错一份 ⇒ BFS 落在旧 schema 上，
        // 而旧 schema 缺 database_uri 会让 MongoDB 连接的 hasDatabaseUri 变 false、格式 3 误走
        // JDBC 分支，静默把连接写坏。故显式挑 build number 更高的那份。
        Map<String, DataSourceDefinitionDto> defByPdkHash = pdkHashes.isEmpty()
                ? Collections.emptyMap()
                : dataSourceDefinitionService.findByPdkHashList(pdkHashes, user)
                    .stream().collect(Collectors.toMap(
                        DataSourceDefinitionDto::getPdkHash, d -> d,
                        GroupInfoService::preferHigherPdkApiBuild));

        // schema BFS 按 pdkHash 记忆化：它是 definition 的纯函数，同型连接结果完全相同。
        // 用的是上面那把 key、这一个循环。
        Map<String, Map<String, String>> bfsByPdkHash = new HashMap<>();
        connections.values().forEach(conn -> {
            String pdkHash = conn.getPdkHash();
            DataSourceDefinitionDto definition = pdkHash != null ? defByPdkHash.get(pdkHash) : null;
            if (definition == null) {
                log.warn("Vault inject: definition not found for connection '{}', pdkHash={}, skipping schema BFS",
                        conn.getName(), conn.getPdkHash());
            }
            Map<String, String> memoizedBfs = definition == null ? null
                    : bfsByPdkHash.computeIfAbsent(pdkHash,
                        h -> ResourceHandler.buildConfigPathToApiKeyMap(definition));
            ResourceHandler.injectVaultSecretsToConnection(conn, vaultSecrets, definition, memoizedBfs);
        });
    }

    /**
     * 同一个 pdkHash 的多份 definition 里挑一份——**保留 pdkAPIBuildNumber 更高的那份**，
     * 复现被批量化替换掉的 {@code findByPdkHash} 的选择规则（按该字段降序取第一条）。
     *
     * <p>字段缺失时优先取有值的那一份：老 criteria 的 {@code lte(...)} 在 Mongo 里
     * 根本不匹配缺字段的文档，所以「有 build number」本身就比「没有」更接近老行为。
     */
    private static DataSourceDefinitionDto preferHigherPdkApiBuild(DataSourceDefinitionDto a,
            DataSourceDefinitionDto b) {
        Integer buildA = a.getPdkAPIBuildNumber();
        Integer buildB = b.getPdkAPIBuildNumber();
        if (buildB == null) return a;
        if (buildA == null) return b;
        return buildB > buildA ? b : a;
    }

    protected List<GroupInfoDto> loadGroupInfosByIds(List<String> groupIds, UserDetail user) {
        if (CollectionUtils.isEmpty(groupIds)) {
            return new ArrayList<>();
        }
        List<ObjectId> ids = groupIds.stream().filter(Objects::nonNull).map(ObjectId::new).collect(Collectors.toList());
        Query query = new Query(Criteria.where("_id").in(ids).and("is_deleted").ne(true));
        return findAllDto(query, user);
    }

	/**
	 * Check if any group is currently being exported via Git
	 * @param groupIds List of group IDs to check
	 * @param user Current user
	 * @throws BizException if any group is currently being exported
	 */
	protected void checkExportingGroups(List<String> groupIds, UserDetail user) {
		if (CollectionUtils.isEmpty(groupIds)) {
			return;
		}

		// Query for records with status=exporting, type=export, groupTransferType=GIT
		// and details.groupId in groupIds
		Query query = new Query();
		query.addCriteria(Criteria.where("type").is(GroupInfoRecordDto.TYPE_EXPORT)
				.and("status").is(GroupInfoRecordDto.STATUS_EXPORTING)
				.and("groupTransferType").is(GroupTransferType.GIT.name())
				.and("details.groupId").in(groupIds));

		List<GroupInfoRecordDto> exportingRecords = groupInfoRecordService.findAllDto(query, user);
		if (CollectionUtils.isEmpty(exportingRecords)) {
			return;
		}

		// 只有还在超时窗口内的记录才算「正在导出」。
		// 超窗的记录一律判死：进程被 kill、TM 节点重启、网络永久挂起，都会让记录停在 exporting
		// 而 performExport 的 catch 永远执行不到 —— 不设窗口，这个分组就被永久锁死。
		// 用记录自身的 operationTime 判断，无需跨 TM 节点协调（记录在共享 Mongo 里）。
		long staleBefore = System.currentTimeMillis() - exportTimeoutMillis();
		Set<String> exportingGroupNames = new HashSet<>();
		for (GroupInfoRecordDto record : exportingRecords) {
			Date operationTime = record.getOperationTime();
			if (operationTime != null && operationTime.getTime() > staleBefore) {
				collectGroupNames(record, exportingGroupNames);
			} else {
				// 把僵尸记录翻成 failed，否则它在导出历史里永远显示「导出中」。
				// 多节点并发翻同一条是幂等的，不需要加锁。
				log.warn("Export record {} stuck in exporting since {}, marking as failed after {} minutes",
						record.getId(), operationTime, exportTimeoutMinutes());
				updateRecordStatus(record.getId(), GroupInfoRecordDto.STATUS_FAILED,
						"Export timed out after " + exportTimeoutMinutes() + " minutes",
						record.getDetails(), user);
			}
		}

		if (!exportingGroupNames.isEmpty()) {
			throw new BizException("GroupInfo.Export.InProgress", String.join(", ", exportingGroupNames));
		}
	}

	private static void collectGroupNames(GroupInfoRecordDto record, Set<String> into) {
		if (CollectionUtils.isEmpty(record.getDetails())) {
			return;
		}
		record.getDetails().stream()
				.map(GroupInfoRecordDetail::getGroupName)
				.filter(Objects::nonNull)
				.forEach(into::add);
	}

	protected int exportTimeoutMinutes() {
		return Math.max(1, exportTimeoutMinutes);
	}

	private long exportTimeoutMillis() {
		return exportTimeoutMinutes() * 60L * 1000L;
	}

    protected void applyResetTaskList(List<GroupInfoDto> groupInfos, Map<String, List<String>> groupResetTask) {
        if (CollectionUtils.isEmpty(groupInfos) || MapUtils.isEmpty(groupResetTask)) {
            return;
        }
        for (GroupInfoDto groupInfo : groupInfos) {
            if (groupInfo == null || groupInfo.getId() == null) {
                continue;
            }
            List<String> resetTaskList = groupResetTask.get(groupInfo.getId().toHexString());
            if (CollectionUtils.isNotEmpty(resetTaskList)) {
                groupInfo.setResetTaskList(resetTaskList);
            }
        }
    }

    protected List<String> collectResetTaskList(List<GroupInfoDto> groupInfos) {
        if (CollectionUtils.isEmpty(groupInfos)) {
            return new ArrayList<>();
        }
        Set<String> resetTaskIds = new LinkedHashSet<>();
        for (GroupInfoDto groupInfo : groupInfos) {
            if (groupInfo == null || CollectionUtils.isEmpty(groupInfo.getResetTaskList())) {
                continue;
            }
            resetTaskIds.addAll(groupInfo.getResetTaskList());
        }
        return new ArrayList<>(resetTaskIds);
    }

    /**
     * 查询连接关联的模型元数据（database 级别 + table/collection 等级别），序列化为导出 payload。
     * taskId 为空的条目为连接原始模型，区别于任务节点派生的模型（后者由 TaskResourceHandler 导出）。
     */
    private List<TaskUpAndLoadDto> buildConnectionMetadataPayload(Collection<String> connectionIds, UserDetail user,
            boolean maskSecrets) {
        List<TaskUpAndLoadDto> payload = new ArrayList<>();
        for (String connectionId : connectionIds) {
            try {
                // database 级别已由 buildConnectionPayload 导出，这里只补充 table/collection/view 等具体表结构
                // taskId 为空：连接原始模型；排除任务派生的模型（任务节点模型已由 TaskResourceHandler 导出）
                Query tableQuery = new Query(
                        Criteria.where("source._id").is(connectionId)
                                .and("metaType").ne("database")
                                .and("taskId").exists(false)
                                .and("is_deleted").ne(true));
                List<MetadataInstancesDto> tableMeta = metadataInstancesService.findAllDto(tableQuery, user);
                for (MetadataInstancesDto meta : tableMeta) {
                    meta.setCreateUser(null);
                    meta.setCustomId(null);
                    meta.setLastUpdBy(null);
                    meta.setUserId(null);
                    if (maskSecrets) {
                        // 表级 metadata 的 source 同样是连接的整份拷贝，凭据在这里也有一份
                        ResourceHandler.maskMirroredSecretFields(meta);
                    }
                    payload.add(new TaskUpAndLoadDto(GroupConstants.COLLECTION_METADATA_INSTANCES,
                            JsonUtil.toJsonUseJackson(meta)));
                }
                log.debug("buildConnectionMetadataPayload: connectionId={}, tableCount={}",
                        connectionId, tableMeta.size());
            } catch (Exception e) {
                log.error("buildConnectionMetadataPayload: failed for connectionId={}", connectionId, e);
            }
        }
        return payload;
    }

    /**
     * 从各类型资源的导出 payload 中提取 id → name 映射。
     * 只处理主资源文档（Task / Connection / Modules / Inspect），跳过元数据等附属条目。
     */
    private Map<String, String> buildResourceIdToNameMap(Map<String, List<TaskUpAndLoadDto>> payloadsByType) {
        Map<String, String> idToName = new HashMap<>();
        Set<String> mainCollections = new HashSet<>(Arrays.asList(
                GroupConstants.COLLECTION_TASK,
                GroupConstants.COLLECTION_CONNECTION,
                GroupConstants.COLLECTION_MODULES,
                GroupConstants.COLLECTION_INSPECT
        ));
        for (List<TaskUpAndLoadDto> items : payloadsByType.values()) {
            for (TaskUpAndLoadDto item : items) {
                if (item.getJson() == null || !mainCollections.contains(item.getCollectionName())) continue;
                String id = extractIdFromJson(item.getJson());
                String name = extractNameFromJson(item.getJson());
                if (StringUtils.isNotBlank(id) && StringUtils.isNotBlank(name)) {
                    idToName.put(id, name);
                }
            }
        }
        return idToName;
    }

    protected List<TaskUpAndLoadDto> buildGroupInfoPayload(List<GroupInfoDto> groupInfos,
                                                           Map<String, String> resourceIdToName) {
        List<TaskUpAndLoadDto> payload = new ArrayList<>();
        if (CollectionUtils.isEmpty(groupInfos)) {
            return payload;
        }
        for (GroupInfoDto groupInfo : groupInfos) {
            // Create a deep copy to avoid modifying the original object
            // This is important because the original object is still needed for Git operations
            GroupInfoDto groupInfoCopy = BeanUtil.deepClone(groupInfo, GroupInfoDto.class);

            if (groupInfoCopy != null) {
                // BeanUtil.deepClone 走 fastjson 序列化，无法正确还原 ObjectId 类型的 BaseDto.id，
                // 反序列化时会 new ObjectId() 生成一个全新的 _id，导致每次导出的 GroupInfo.json 里
                // 分组 _id 都不同、且与 DB 不一致（ResourceItem.id 是 String，不受影响）。
                // 这里显式用源对象的 _id 覆盖回去，保证导出严格保留分组 _id、实现跨环境强一致。
                groupInfoCopy.setId(groupInfo.getId());
                groupInfoCopy.setCreateUser(null);
                groupInfoCopy.setCustomId(null);
                groupInfoCopy.setLastUpdBy(null);
                // 保留 userId，导入时需要保持与导出环境一致
                // 保留 _id 以便跨环境导入时保持 _id 一致
                groupInfoCopy.setLastUpdAt(null);
                groupInfoCopy.setCreateAt(null);

                // Populate resource names for migration convenience
                if (CollectionUtils.isNotEmpty(groupInfoCopy.getResourceItemList()) && !resourceIdToName.isEmpty()) {
                    for (ResourceItem item : groupInfoCopy.getResourceItemList()) {
                        if (item.getId() != null) {
                            item.setName(resourceIdToName.get(item.getId()));
                        }
                    }
                }

                // Remove sensitive token information from gitInfo before export
                // to prevent GitHub Push Protection from blocking the push
                if (groupInfoCopy.getGitInfo() != null) {
                    groupInfoCopy.getGitInfo().setToken(null);
                }

                payload.add(new TaskUpAndLoadDto("GroupInfo", JsonUtil.toJsonUseJackson(groupInfoCopy)));
            }
        }
        return payload;
    }

    protected void collectGroupInfoPayload(List<TaskUpAndLoadDto> payload, List<GroupInfoDto> groupInfos) {
        if (CollectionUtils.isEmpty(payload)) {
            return;
        }
        for (TaskUpAndLoadDto taskUpAndLoadDto : payload) {
            if (!GroupConstants.COLLECTION_GROUP_INFO.equals(taskUpAndLoadDto.getCollectionName())
                    || StringUtils.isBlank(taskUpAndLoadDto.getJson())) {
                continue;
            }
            GroupInfoDto groupInfoDto = JsonUtil.parseJsonUseJackson(taskUpAndLoadDto.getJson(), GroupInfoDto.class);
            if (groupInfoDto != null) {
                groupInfos.add(groupInfoDto);
            }
        }
    }

	protected GroupInfoRecordDto buildExportRecord(String type, UserDetail user, List<GroupInfoRecordDetail> details,
											 String fileName, ExportGroupRequest exportGroupRequest, GroupInfoDto groupInfoDto) {
		GroupTransferType groupTransferType = exportGroupRequest.getGroupTransferType();
		GroupInfoRecordDto recordDto = new GroupInfoRecordDto();
		recordDto.setType(type);
		recordDto.setGroupTransferType(groupTransferType.name());
		switch (groupTransferType) {
			case FILE -> recordDto.setFileName(fileName);
			case GIT -> recordDto.setFileName(groupInfoDto.getGitInfo().getRepoUrl());
		}
		recordDto.setStatus(GroupInfoRecordDto.STATUS_EXPORTING);
		recordDto.setOperator(user == null ? null : user.getUsername());
		recordDto.setOperationTime(new Date());
		recordDto.setDetails(details);
		return recordDto;
	}

    protected GroupInfoRecordDto buildRecord(String type, UserDetail user, List<GroupInfoRecordDetail> details,
            String fileName) {
        GroupInfoRecordDto recordDto = new GroupInfoRecordDto();
        recordDto.setType(type);
        recordDto.setFileName(fileName);
        if (GroupInfoRecordDto.TYPE_EXPORT.equals(type)) {
            recordDto.setStatus(GroupInfoRecordDto.STATUS_EXPORTING);
        } else if (GroupInfoRecordDto.TYPE_IMPORT.equals(type)) {
            recordDto.setStatus(GroupInfoRecordDto.STATUS_IMPORTING);
        }
        recordDto.setOperator(user == null ? null : user.getUsername());
        recordDto.setOperationTime(new Date());
        recordDto.setDetails(details);
        return recordDto;
    }

    protected void updateRecordStatus(ObjectId recordId, String status, String message,
            List<GroupInfoRecordDetail> details, UserDetail user) {
        if (recordId == null) {
            return;
        }
        Update update = new Update().set("status", status);
        if (message != null) {
            update.set("message", message);
        }
        update.set("details", details);
        update.set("progress", 100);
        groupInfoRecordService.updateById(recordId, update, user);
    }

	protected void updateGitOperationStep(GroupInfoRecordDto recordDto, UserDetail user) {
		if (recordDto == null) {
			return;
		}
		ObjectId id = recordDto.getId();
		if (null == id) {
			return;
		}
		List<GitOperationStep> gitOperationSteps = recordDto.getGitOperationSteps();
		if (CollectionUtils.isEmpty(gitOperationSteps)) {
			return;
		}
		Update update = new Update().set("gitOperationSteps", gitOperationSteps);
		groupInfoRecordService.updateById(id, update, user);
	}

    /**
     * Update import progress in the record.
     *
     * @param recordId Record ID
     * @param progress Progress percentage (0-100)
     * @param details  Record details
     * @param user     User details
     */
    protected void updateImportProgress(ObjectId recordId, int progress, List<GroupInfoRecordDetail> details, UserDetail user) {
        if (recordId == null) {
            return;
        }
        Update update = new Update().set("progress", progress);
        if (details != null) {
            update.set("details", details);
        }
        groupInfoRecordService.updateById(recordId, update, user);
        log.debug("Import progress updated, recordId={}, progress={}%", recordId, progress);
    }

    /**
     * Calculate progress percentage based on imported and total resources.
     *
     * @param imported Imported resource count
     * @param total    Total resource count
     * @return Progress percentage (0-100)
     */
    protected int calculateProgress(int imported, int total) {
        if (total == 0) {
            return 0;
        }
        return Math.min(99, (int) ((imported * 100.0) / total));
    }

    /**
     * 构建导出记录详情
     */
    protected List<GroupInfoRecordDetail> buildExportRecordDetails(List<GroupInfoDto> groupInfos, Map<ResourceType, List<?>> resourcesByType) {
        List<GroupInfoRecordDetail> details = new ArrayList<>();
        for (GroupInfoDto groupInfo : groupInfos) {
            GroupInfoRecordDetail detail = new GroupInfoRecordDetail();
            if (groupInfo.getId() != null) {
                detail.setGroupId(groupInfo.getId().toHexString());
            }
            detail.setGroupName(groupInfo.getName());
            Map<ResourceType, Map<String, ?>> resourceMapsByType = new HashMap<>();
            for (Map.Entry<ResourceType, List<?>> entry : resourcesByType.entrySet()) {
                Map<String, Object> resourceMap = new HashMap<>();
                for (Object resource : entry.getValue()) {
                    String id = getResourceId(resource);
                    if (id != null) {
                        resourceMap.put(id, resource);
                    }
                }
                resourceMapsByType.put(entry.getKey(), resourceMap);
            }
            fillRecordDetails(detail, groupInfo, resourceMapsByType, GroupInfoRecordDetail.RecordAction.EXPORTED);
            details.add(detail);
        }
        return details;
    }

    protected List<ResourceItem> mapResourceItems(List<ResourceItem> items, Map<String, String> idMap,GroupInfoRecordDetail groupInfoRecordDetail,Map<String, Object> moduleImportResult,Map<String, Object> taskImportResult) {
        if (CollectionUtils.isEmpty(items)) {
            return new ArrayList<>();
        }
        List<ResourceItem> mapped = new ArrayList<>();
        Map<String, GroupInfoRecordDetail.RecordDetail> recordDetailMap = groupInfoRecordDetail.getRecordDetails().stream()
                .collect(Collectors.toMap(GroupInfoRecordDetail.RecordDetail::getResourceId, Function.identity(),
                        (oldVal, newVal) -> newVal));
        for (ResourceItem item : items) {
            if (item == null || StringUtils.isBlank(item.getId()) || item.getType() == null) {
                continue;
            }
            ResourceItem copy = new ResourceItem();
            copy.setType(item.getType());
            if (item.getType() == ResourceType.MIGRATE_TASK || item.getType() == ResourceType.SYNC_TASK) {
                String newId = idMap.get(item.getId());
                if (StringUtils.isNotBlank(newId)) {
                    copy.setId(newId);
                } else {
                    copy.setId(item.getId());
                }
            } else {
                copy.setId(item.getId());

            }
            updateRecordAction(item.getId(), copy.getId(), item.getType() == ResourceType.MODULE ? moduleImportResult : taskImportResult, recordDetailMap);
            if (item.getType() != ResourceType.MODULE) {
                attachImportWarnings(item.getId(), taskImportResult, recordDetailMap);
            }
            mapped.add(copy);
        }
        return mapped;
    }

    /**
     * 任务导入成功但有非致命警告（如告警接收人映射不到）时挂到报告行上，不改 action。
     */
    @SuppressWarnings("unchecked")
    protected void attachImportWarnings(String resourceId, Map<String, Object> importResult,
                                        Map<String, GroupInfoRecordDetail.RecordDetail> recordDetailMap) {
        if (MapUtils.isEmpty(importResult) || !(importResult.get(TaskService.IMPORT_WARNINGS_KEY) instanceof Map<?, ?> all)) {
            return;
        }
        Object warnings = all.get(resourceId);
        if (!(warnings instanceof List<?> list) || list.isEmpty()) {
            return;
        }
        String message = String.join("; ", (List<String>) list);
        recordDetailMap.computeIfPresent(resourceId, (k, v) -> {
            v.setMessage(StringUtils.isBlank(v.getMessage()) ? message : v.getMessage() + " | " + message);
            return v;
        });
    }

    protected void updateRecordAction(String resourceId,String newId,Map<String, Object> importResult,Map<String, GroupInfoRecordDetail.RecordDetail> recordDetailMap){
        if(MapUtils.isNotEmpty(importResult) && importResult.containsKey(newId)) {
            if(importResult.get(newId) instanceof Long count){
                if(count > 0) {
                    recordDetailMap.computeIfPresent(resourceId, (k, v) -> {
                        v.setAction(GroupInfoRecordDetail.RecordAction.REPLACED);
                        return v;
                    });
                }else {
                    recordDetailMap.computeIfPresent(resourceId, (k, v) -> {
                        v.setAction(GroupInfoRecordDetail.RecordAction.NO_UPDATE);
                        return v;
                    });
                }
            }else if(importResult.get(newId) instanceof String message){
                recordDetailMap.computeIfPresent(resourceId, (k, v) -> {
                    v.setAction(GroupInfoRecordDetail.RecordAction.ERRORED);
                    v.setMessage(message);
                    return v;
                });
            }
        }else{
            recordDetailMap.computeIfPresent(resourceId, (k, v) -> {
                v.setAction(GroupInfoRecordDetail.RecordAction.IMPORTED);
                return v;
            });
        }
    }

    protected Map<String, String> renameDuplicateGroups(List<GroupInfoDto> groupInfos, UserDetail user) {
        Map<String, String> renamedGroups = new HashMap<>();
        if (CollectionUtils.isEmpty(groupInfos)) {
            return renamedGroups;
        }

        // 收集导入 group 的 _id，用于区分新增和更新
        List<ObjectId> importIds = groupInfos.stream()
                .filter(g -> g != null && g.getId() != null)
                .map(GroupInfoDto::getId)
                .collect(Collectors.toList());
        Set<String> existingImportIds = importIds.isEmpty()
                ? Collections.emptySet()
                : findAllDto(new Query(Criteria.where("_id").in(importIds)), user).stream()
                    .map(g -> g.getId().toHexString())
                    .collect(Collectors.toSet());

        // 只对新增（DB 中不存在该 _id）的 group 检查名称冲突
        for (GroupInfoDto groupInfo : groupInfos) {
            if (groupInfo == null || groupInfo.getId() == null || StringUtils.isBlank(groupInfo.getName())) {
                continue;
            }
            // 已存在的 group 会被 upsert 覆盖，不需要重命名
            if (existingImportIds.contains(groupInfo.getId().toHexString())) {
                continue;
            }
            // 新增 group，检查是否有同名的其他 group
            Query query = new Query(Criteria.where("name").is(groupInfo.getName())
                    .and("_id").ne(groupInfo.getId())
                    .and("is_deleted").ne(true));
            query.fields().include("_id", "name");
            List<GroupInfoDto> sameNameGroups = findAllDto(query, user);
            for (GroupInfoDto existing : sameNameGroups) {
                String backupName = existing.getName() + GroupConstants.BACKUP_NAME_SEPARATOR
                        + System.currentTimeMillis();
                updateById(existing.getId(), Update.update("name", backupName), user);
                renamedGroups.put(existing.getName(), backupName);
                log.info("Duplicate group name handled, originalName={}, backupName={}, existingId={}, importId={}",
                        existing.getName(), backupName, existing.getId(), groupInfo.getId());
            }
        }
        return renamedGroups;
    }

    protected List<DataSourceEntity> loadConnections(Set<String> connectionIds) {
        if (CollectionUtils.isEmpty(connectionIds)) {
            return new ArrayList<>();
        }
        List<ObjectId> objectIds = connectionIds.stream().map(ObjectId::new).collect(Collectors.toList());
        return dataSourceService.findAllEntity(new Query(Criteria.where("_id").in(objectIds)));
    }

    private String buildProjectName(List<GroupInfoDto> groupInfos) {
        if (CollectionUtils.size(groupInfos) == 1) {
            GroupInfoDto groupInfo = groupInfos.get(0);
            if (groupInfo != null && StringUtils.isNotBlank(groupInfo.getName())) {
                return groupInfo.getName();
            }
        }
        return GroupConstants.BATCH_EXPORT_FILE_PREFIX;
    }

    /**
     * 构建用户/角色/权限导出数据，存放在 User/ 目录下。
     * 收集范围：groupInfos 中所有 userId 对应的用户及其角色映射。
     * 导出规则（统一按 BASE_DTO_VOLATILE_FIELDS 排除字段）：
     *  - User：排除 BASE_DTO_VOLATILE_FIELDS + accessCode/roleMappings/permissions
     *  - Role：排除 BASE_DTO_VOLATILE_FIELDS + userEmail（不再需要辅助字段）
     *  - RoleMapping：排除 BASE_DTO_VOLATILE_FIELDS + role（嵌套关联对象）
     *  - UserIdEmailMap：userId → email 的辅助映射，供 Connection/Task user_id 转换
     */
    private Map<String, byte[]> buildUserExportData(List<GroupInfoDto> groupInfos, UserDetail user) {
        // 1. 收集所有 groupInfo 的 userId
        Set<String> userIdStrings = groupInfos.stream()
                .filter(g -> StringUtils.isNotBlank(g.getUserId()))
                .map(GroupInfoDto::getUserId)
                .collect(Collectors.toCollection(LinkedHashSet::new));

        // 同时加入当前登录用户，确保导出包含操作者自身的用户/角色/权限数据
        if (user != null && StringUtils.isNotBlank(user.getUserId())) {
            userIdStrings.add(user.getUserId());
        }

        if (userIdStrings.isEmpty()) {
            return Collections.emptyMap();
        }

        // 2. 查询 User DTO
        List<ObjectId> userObjectIds = userIdStrings.stream()
                .map(id -> { try { return new ObjectId(id); } catch (Exception e) { return null; } })
                .filter(Objects::nonNull)
                .collect(Collectors.toList());
        List<UserDto> userDtos = userService.findAll(
                Query.query(Criteria.where("_id").in(userObjectIds)));
        if (userDtos.isEmpty()) {
            return Collections.emptyMap();
        }

        // 3. 构建 userId → email 映射（用于 Connection/Task user_id 转换）
        Map<String, String> userIdEmailMap = new LinkedHashMap<>();
        for (UserDto dto : userDtos) {
            if (dto.getId() != null && StringUtils.isNotBlank(dto.getEmail())) {
                userIdEmailMap.put(dto.getId().toHexString(), dto.getEmail());
            }
        }

        // 4. 查询 RoleMapping DTO（principalType=USER，关联导出用户的角色）
        List<RoleMappingDto> roleMappingDtos = new ArrayList<>(roleMappingService.findAll(
                Query.query(Criteria.where("principalType").is("USER")
                        .and("principalId").in(new ArrayList<>(userIdStrings)))));

        // 5. 收集 roleIds，查询 Role DTO
        Set<ObjectId> roleIds = roleMappingDtos.stream()
                .map(RoleMappingDto::getRoleId)
                .filter(Objects::nonNull)
                .collect(Collectors.toCollection(LinkedHashSet::new));
        List<RoleDto> roleDtos = roleIds.isEmpty() ? Collections.emptyList()
                : roleService.findAll(Query.query(Criteria.where("_id").in(roleIds)));

        // 6. 同时导出 principalType=PERMISSION 的 RoleMapping（角色与权限项的关联）
        if (!roleIds.isEmpty()) {
            roleMappingDtos.addAll(roleMappingService.findAll(
                    Query.query(Criteria.where("principalType").is("PERMISSION")
                            .and("roleId").in(new ArrayList<>(roleIds)))));
        }

        // 7. 构建 User 导出列表（排除 BASE_DTO_VOLATILE_FIELDS + 环境特定字段）
        // 注：BaseService.findAll 在 DTO 转换时主动剔除了 password，需单独从 User 实体补充
        Map<String, String> userPasswordMap = buildUserPasswordMap(userObjectIds);
        Set<String> userExtraExclude = new HashSet<>(Arrays.asList("accessCode", "roleMappings", "permissions"));
        List<Map<String, Object>> userExportList = userDtos.stream()
                .map(dto -> {
                    Map<String, Object> map = dtoToExportMap(dto, userExtraExclude);
                    if (dto.getId() != null) {
                        String pwd = userPasswordMap.get(dto.getId().toHexString());
                        if (pwd != null) map.put("password", pwd);
                    }
                    return map;
                })
                .collect(Collectors.toList());

        // 8. 构建 Role 导出列表（排除 BASE_DTO_VOLATILE_FIELDS；userEmail 不再导出）
        List<Map<String, Object>> roleExportList = roleDtos.stream()
                .map(dto -> dtoToExportMap(dto, Collections.singleton("userEmail")))
                .collect(Collectors.toList());

        // 9. 构建 RoleMapping 导出列表（排除 BASE_DTO_VOLATILE_FIELDS + role 嵌套字段）
        List<Map<String, Object>> roleMappingExportList = roleMappingDtos.stream()
                .map(dto -> dtoToExportMap(dto, Collections.singleton("role")))
                .collect(Collectors.toList());

        // 10. 序列化并构建文件内容
        try {
            Map<String, byte[]> result = new LinkedHashMap<>();
            result.put(GroupConstants.USER_EXPORT_USERS_FILE,
                    toUserExportBytes(GroupConstants.COLLECTION_USER, userExportList));
            result.put(GroupConstants.USER_EXPORT_ROLES_FILE,
                    toUserExportBytes(GroupConstants.COLLECTION_ROLE, roleExportList));
            result.put(GroupConstants.USER_EXPORT_ROLE_MAPPINGS_FILE,
                    toUserExportBytes(GroupConstants.COLLECTION_ROLE_MAPPING, roleMappingExportList));
            result.put(GroupConstants.USER_EXPORT_ID_EMAIL_MAP_FILE,
                    toUserIdEmailMapBytes(userIdEmailMap));
            log.info("User export data built: users={}, roles={}, roleMappings={}",
                    userExportList.size(), roleExportList.size(), roleMappingExportList.size());
            return result;
        } catch (Exception e) {
            log.error("Failed to build user export data", e);
            return Collections.emptyMap();
        }
    }

    /**
     * 将用户相关数据序列化为 [{collectionName, json}] 格式的字节数组，与其他导出文件格式一致。
     */
    private byte[] toUserExportBytes(String collectionName, List<Map<String, Object>> items) {
        try {
            List<Map<String, Object>> expanded = new ArrayList<>(items.size());
            for (Map<String, Object> item : items) {
                Map<String, Object> wrapper = new LinkedHashMap<>();
                wrapper.put("collectionName", collectionName);
                wrapper.put("json", item);
                expanded.add(wrapper);
            }
            return EXPORT_MAPPER.writeValueAsBytes(expanded);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize " + collectionName + " export data", e);
        }
    }

    /**
     * 将 userId→email 映射序列化为 [{collectionName: "UserIdEmailMap", json: {...}}] 格式。
     */
    private byte[] toUserIdEmailMapBytes(Map<String, String> map) {
        try {
            List<Map<String, Object>> expanded = new ArrayList<>();
            Map<String, Object> wrapper = new LinkedHashMap<>();
            wrapper.put("collectionName", GroupConstants.COLLECTION_USER_ID_EMAIL_MAP);
            wrapper.put("json", map);
            expanded.add(wrapper);
            return EXPORT_MAPPER.writeValueAsBytes(expanded);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize UserIdEmailMap export data", e);
        }
    }

    /**
     * 包清单（[ADR-0034] D3）：根级 sidecar，只记「本包是否已脱敏」这一位。
     *
     * 取值必须是**本次导出实际发生**的脱敏结果（{@link #resolveMaskSecrets} 的返回值），
     * 不是入参要的那个——GIT 会强制覆盖入参，跟着入参写就等于骗导入侧「包里的空值可信」。
     */
    private byte[] buildPackageManifest(boolean maskSecrets) {
        Map<String, Object> manifest = new LinkedHashMap<>();
        manifest.put(GroupConstants.MANIFEST_KEY_SECRETS_MASKED, maskSecrets);
        return JsonUtil.toJsonUseJackson(manifest).getBytes(StandardCharsets.UTF_8);
    }

    private Map<String, byte[]> buildExportContents(List<TaskUpAndLoadDto> groupInfoPayload,
            Map<String, List<TaskUpAndLoadDto>> payloadsByType,
            Map<String, byte[]> userExportContents,
            boolean maskSecrets) {
        Map<String, byte[]> contents = new LinkedHashMap<>();

        // export-manifest.json — 根级 sidecar，标记本包是否已脱敏（[ADR-0034] D3）
        contents.put(GroupConstants.PACKAGE_MANIFEST_FILE, buildPackageManifest(maskSecrets));

        // GroupInfo.json — 根目录，无子目录
        contents.put("GroupInfo.json", toJsonBytes(groupInfoPayload));

        // API/MetadataDefinition.json — API 子目录
        List<TaskUpAndLoadDto> metadataDefPayload = payloadsByType.getOrDefault(
                ResourceType.METADATA_DEFINITION.name(), Collections.emptyList());
        if (!metadataDefPayload.isEmpty()) {
            contents.put("API/MetadataDefinition.json", toJsonBytes(metadataDefPayload));
        }

        // Connection/ — 每个连接独立 Config 和 Metadata 文件
        buildConnectionFileContents(payloadsByType, contents);

        // Task/ — 每个任务独立文件（包含任务配置和对应元数据）
        buildTaskFileContents(
                payloadsByType.getOrDefault(ResourceType.MIGRATE_TASK.name(), Collections.emptyList()),
                "_MigrateTask.json", contents);
        buildTaskFileContents(
                payloadsByType.getOrDefault(ResourceType.SYNC_TASK.name(), Collections.emptyList()),
                "_SyncTask.json", contents);
        buildTaskFileContents(
                payloadsByType.getOrDefault(ResourceType.SHARE_CACHE.name(), Collections.emptyList()),
                "_ShareCache.json", contents);

        // Task/ — 校验任务（每条独立文件）
        for (TaskUpAndLoadDto item : payloadsByType.getOrDefault(ResourceType.INSPECT_TASK.name(), Collections.emptyList())) {
            if (!GroupConstants.COLLECTION_INSPECT.equals(item.getCollectionName())) continue;
            String id = extractIdFromJson(item.getJson());
            if (StringUtils.isBlank(id)) continue;
            contents.put("Task/" + id + "_ValidateTask.json", toJsonBytes(List.of(item)));
        }

        // API/ — 每个模块独立文件
        for (TaskUpAndLoadDto item : payloadsByType.getOrDefault(ResourceType.MODULE.name(), Collections.emptyList())) {
            if (!GroupConstants.COLLECTION_MODULES.equals(item.getCollectionName())) continue;
            String id = extractIdFromJson(item.getJson());
            if (StringUtils.isBlank(id)) continue;
            contents.put("API/" + id + "_Module.json", toJsonBytes(List.of(item)));
        }

        // User/ — 用户/角色/权限信息
        if (!userExportContents.isEmpty()) {
            contents.putAll(userExportContents);
        }

        return contents;
    }

    /**
     * 每个连接生成独立的 Config 和 Metadata 文件，放在 Connection/ 子目录下。
     * payload 中连接配置项（COLLECTION_CONNECTION）和元数据项（COLLECTION_METADATA_INSTANCES）
     * 通过 datasourceInstanceId 关联到各自连接。
     */
    private void buildConnectionFileContents(Map<String, List<TaskUpAndLoadDto>> payloadsByType,
            Map<String, byte[]> contents) {
        List<TaskUpAndLoadDto> payload = payloadsByType.getOrDefault(
                ResourceType.CONNECTION.name(), Collections.emptyList());
        if (payload.isEmpty()) return;

        // 第一次遍历：收集 connectionId 集合
        Set<String> connIds = new LinkedHashSet<>();
        for (TaskUpAndLoadDto item : payload) {
            if (GroupConstants.COLLECTION_CONNECTION.equals(item.getCollectionName())) {
                String id = extractIdFromJson(item.getJson());
                if (StringUtils.isNotBlank(id)) {
                    connIds.add(id);
                }
            }
        }

        // 第二次遍历：按 source._id 将元数据分组到各连接（source._id 存储的是连接 ID）
        Map<String, List<TaskUpAndLoadDto>> metadataByConnId = new LinkedHashMap<>();
        for (TaskUpAndLoadDto item : payload) {
            if (GroupConstants.COLLECTION_METADATA_INSTANCES.equals(item.getCollectionName())) {
                String sourceId = extractNestedFieldFromJson(item.getJson(), "source", "_id");
                if (connIds.contains(sourceId)) {
                    metadataByConnId.computeIfAbsent(sourceId, k -> new ArrayList<>()).add(item);
                }
            }
        }

        // 第三次遍历：写出每个连接的独立文件（以 id 命名）
        for (TaskUpAndLoadDto item : payload) {
            if (!GroupConstants.COLLECTION_CONNECTION.equals(item.getCollectionName())) continue;
            String id = extractIdFromJson(item.getJson());
            if (StringUtils.isBlank(id)) continue;
            contents.put("Connection/" + id + "_Connection_Config.json", toJsonBytes(List.of(item)));
            List<TaskUpAndLoadDto> metadataItems = metadataByConnId.getOrDefault(id, Collections.emptyList());
            if (!metadataItems.isEmpty()) {
                contents.put("Connection/" + id + "_Connection_Metadata.json", toJsonBytes(metadataItems));
            }
        }
    }

    /**
     * 按任务为单位生成独立文件（包含任务配置 + 该任务的元数据）。
     * payload 结构：[taskConfig, meta1, meta2, ..., taskConfig2, meta3, ...]
     * 每个 COLLECTION_TASK 项开启一个新的任务分组，后续非 COLLECTION_TASK 项归属该分组。
     */
    private void buildTaskFileContents(List<TaskUpAndLoadDto> payload, String suffix,
            Map<String, byte[]> contents) {
        List<TaskUpAndLoadDto> currentGroup = null;
        String currentId = null;
        for (TaskUpAndLoadDto item : payload) {
            if (GroupConstants.COLLECTION_TASK.equals(item.getCollectionName())) {
                // 保存上一个任务分组
                if (currentId != null && currentGroup != null && !currentGroup.isEmpty()) {
                    contents.put("Task/" + currentId + suffix, toJsonBytes(currentGroup));
                }
                currentId = extractIdFromJson(item.getJson());
                currentGroup = new ArrayList<>();
                currentGroup.add(item);
            } else if (currentGroup != null) {
                currentGroup.add(item);
            }
        }
        // 保存最后一个任务分组
        if (currentId != null && currentGroup != null && !currentGroup.isEmpty()) {
            contents.put("Task/" + currentId + suffix, toJsonBytes(currentGroup));
        }
    }

    /** 从 JSON 中提取 id 或 _id 字段值（支持 ObjectId 的 {$oid:...} 格式） */
    private String extractIdFromJson(String json) {
        if (StringUtils.isBlank(json)) return null;
        try {
            Map<String, Object> map = JsonUtil.parseJsonUseJackson(json, new TypeReference<>() {});
            if (map == null) return null;
            Object idObj = map.containsKey("id") ? map.get("id") : map.get("_id");
            if (idObj instanceof String s) return s;
            if (idObj instanceof Map<?, ?> m) {
                Object oid = m.get("$oid");
                if (oid instanceof String s) return s;
            }
            return idObj != null ? idObj.toString() : null;
        } catch (Exception ignored) {
            return null;
        }
    }

    /** 从 JSON 中提取指定字段的字符串值 */
    private String extractFieldFromJson(String json, String field) {
        if (StringUtils.isBlank(json)) return null;
        try {
            Map<String, Object> map = JsonUtil.parseJsonUseJackson(json, new TypeReference<>() {});
            if (map == null) return null;
            Object val = map.get(field);
            if (val instanceof String s) return s;
            return val != null ? val.toString() : null;
        } catch (Exception ignored) {
            return null;
        }
    }

    /** 从 JSON 中提取嵌套字段值，例如 extractNestedFieldFromJson(json, "source", "_id") */
    @SuppressWarnings("unchecked")
    private String extractNestedFieldFromJson(String json, String parentField, String childField) {
        if (StringUtils.isBlank(json)) return null;
        try {
            Map<String, Object> map = JsonUtil.parseJsonUseJackson(json, new TypeReference<>() {});
            if (map == null) return null;
            Object parent = map.get(parentField);
            if (!(parent instanceof Map)) return null;
            Object val = ((Map<String, Object>) parent).get(childField);
            if (val instanceof String s) return s;
            return val != null ? val.toString() : null;
        } catch (Exception ignored) {
            return null;
        }
    }

    /** 将资源名称中不允许用于文件名的字符替换为下划线 */
    private String sanitizeFileName(String name) {
        if (name == null) return "unknown";
        return name.replaceAll("[/\\\\:*?\"<>|]", "_").trim();
    }

    /**
     * 将 TaskUpAndLoadDto 列表序列化为格式化 JSON 字节数组。
     * 每个 item 的 json 字段（原始转义字符串）会被反序列化为嵌套对象后再输出，
     * 避免 PR diff 中出现大量转义字符，且配合 EXPORT_MAPPER 的字段排序保证 diff 稳定。
     */
    private byte[] toJsonBytes(List<TaskUpAndLoadDto> items) {
        try {
            List<Map<String, Object>> expanded = new ArrayList<>(items.size());
            for (TaskUpAndLoadDto item : items) {
                Map<String, Object> map = new LinkedHashMap<>();
                map.put("collectionName", item.getCollectionName());
                if (item.getJson() != null) {
                    map.put("json", parseAndStripExportJson(item.getCollectionName(), item.getJson()));
                }
                expanded.add(map);
            }
            return EXPORT_MAPPER.writeValueAsBytes(expanded);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize export content to JSON", e);
        }
    }

    /**
     * 将 json 字符串解析为对象，并按集合类型剔除不应导出的运行时状态字段。
     * 解析失败时返回原始字符串（兜底）。
     */
    @SuppressWarnings("unchecked")
    private Object parseAndStripExportJson(String collectionName, String json) {
        try {
            Object parsed = EXPORT_MAPPER.readValue(json, Object.class);
            if (!(parsed instanceof Map)) return parsed;
            Map<String, Object> doc = (Map<String, Object>) parsed;
            // 各集合独有的剔除逻辑
            if (GroupConstants.COLLECTION_CONNECTION.equals(collectionName)) {
                CONNECTION_EXPORT_EXCLUDED_FIELDS.forEach(doc::remove);
            } else if (GroupConstants.COLLECTION_TASK.equals(collectionName)) {
                TASK_EXPORT_EXCLUDED_FIELDS.forEach(doc::remove);
            } else if (GroupConstants.COLLECTION_INSPECT.equals(collectionName)) {
                INSPECT_EXPORT_EXCLUDED_FIELDS.forEach(doc::remove);
            } else if (GroupConstants.COLLECTION_GROUP_INFO.equals(collectionName)) {
                doc.remove("createTime");
                Object gitInfoObj = doc.get("gitInfo");
                if (gitInfoObj instanceof Map) {
                    Map<String, Object> gitInfo = (Map<String, Object>) gitInfoObj;
                    BASE_DTO_VOLATILE_FIELDS.forEach(gitInfo::remove);
                }
            }
            // 通用时间戳/操作人字段：所有集合类型统一剔除
            COMMON_VOLATILE_FIELDS.forEach(doc::remove);
            return doc;
        } catch (Exception ignored) {
            return json;
        }
    }

    protected String buildGroupExportFileName(List<GroupInfoDto> groupInfos, String yyyymmdd) {
        if (CollectionUtils.size(groupInfos) == 1) {
            GroupInfoDto groupInfo = groupInfos.get(0);
            if (groupInfo != null && StringUtils.isNotBlank(groupInfo.getName())) {
                return groupInfo.getName() + "-" + yyyymmdd;
            }
        }
        return "group_batch" + "-" + yyyymmdd;
    }

    /**
     * 按资源类型提取资源 ID
     *
     * @param groupInfos 分组列表
     * @return 资源类型到 ID 集合的映射
     */
    protected Map<ResourceType, Set<String>> extractResourceIdsByType(List<GroupInfoDto> groupInfos) {
        Map<ResourceType, Set<String>> result = new LinkedHashMap<>();
        if (CollectionUtils.isEmpty(groupInfos)) {
            return result;
        }
        for (GroupInfoDto groupInfo : groupInfos) {
            if (CollectionUtils.isEmpty(groupInfo.getResourceItemList())) {
                continue;
            }
            for (ResourceItem item : groupInfo.getResourceItemList()) {
                if (item != null && item.getType() != null && StringUtils.isNotBlank(item.getId())) {
                    result.computeIfAbsent(item.getType(), k -> new LinkedHashSet<>()).add(item.getId());
                }
            }
        }
        return result;
    }

    /**
     * 获取资源 ID
     */
    protected String getResourceId(Object resource) {
        if (resource instanceof TaskDto) {
            ObjectId id = ((TaskDto) resource).getId();
            return id == null ? null : id.toHexString();
        } else if (resource instanceof ModulesDto) {
            ObjectId id = ((ModulesDto) resource).getId();
            return id == null ? null : id.toHexString();
        } else if(resource instanceof InspectDto) {
            ObjectId id = ((InspectDto) resource).getId();
            return id == null ? null : id.toHexString();
        }
        return null;
    }

    /**
     * 获取资源名称
     */
    protected String getResourceName(Object resource) {
        if (resource instanceof TaskDto) {
            return ((TaskDto) resource).getName();
        } else if (resource instanceof ModulesDto) {
            return ((ModulesDto) resource).getName();
        } else if(resource instanceof InspectDto) {
            return ((InspectDto) resource).getName();
        }
        return null;
    }

    /**
     * 构建导入记录详情（新版本，使用资源处理器）
     */
    protected List<GroupInfoRecordDetail> buildImportRecordDetails(List<GroupInfoDto> groupInfos, Map<ResourceType, Map<String, ?>> resourceMapsByType){
        List<GroupInfoRecordDetail> details = new ArrayList<>();
        for (GroupInfoDto groupInfo : groupInfos) {
            GroupInfoRecordDetail detail = new GroupInfoRecordDetail();
            if (groupInfo.getId() != null) {
                detail.setGroupId(groupInfo.getId().toHexString());
            }
            detail.setGroupName(groupInfo.getName());
            fillRecordDetails(detail, groupInfo, resourceMapsByType, GroupInfoRecordDetail.RecordAction.IMPORTING);
            details.add(detail);
        }
        return details;
    }


    /**
     * 填充记录详情
     */
    protected void fillRecordDetails(GroupInfoRecordDetail detail, GroupInfoDto groupInfo,
                                     Map<ResourceType, Map<String, ?>> resourceMapsByType,
                                     GroupInfoRecordDetail.RecordAction successAction) {
        List<ResourceItem> items = groupInfo.getResourceItemList();
        List<String> resetTaskList = groupInfo.getResetTaskList();
        if (detail == null || CollectionUtils.isEmpty(items)) {
            return;
        }

        for (ResourceItem item : items) {
            if (item == null || StringUtils.isBlank(item.getId()) || item.getType() == null) {
                continue;
            }
            GroupInfoRecordDetail.RecordDetail recordDetail = new GroupInfoRecordDetail.RecordDetail();
            recordDetail.setResourceType(item.getType());
            recordDetail.setResourceId(item.getId());
            if(resetTaskList != null && resetTaskList.contains(item.getId())) {
                recordDetail.setReset(true);
            }
            // 通过资源处理器解析资源名称
            ResourceHandler handler = resourceHandlerRegistry.getHandler(item.getType());
            String resourceName = null;
            if (handler != null) {
                Map<String, ?> resourceMap = resourceMapsByType.get(item.getType());
                if (resourceMap != null) {
                    resourceName = handler.resolveResourceName(item.getId(), resourceMap);
                }
            }
            recordDetail.setResourceName(resourceName);

            if (resourceName == null) {
                recordDetail.setAction(GroupInfoRecordDetail.RecordAction.ERRORED);
                recordDetail.setMessage("missing");
            } else {
                recordDetail.setAction(successAction);
            }
            detail.getRecordDetails().add(recordDetail);
        }
    }

	public String lastestTagName(String groupId) {
		GroupInfoDto groupInfoDto = findById(new ObjectId(groupId));
		if (null == groupInfoDto) {
			throw new IllegalArgumentException(String.format("Group not exists: %s", groupId));
		}
		GroupGitInfoDto gitInfo = groupInfoDto.getGitInfo();
		if (null == gitInfo) {
			throw new IllegalArgumentException("The project does not have a git repository set up");
		}
		GitService gitService = gitServiceRouter.route(gitInfo);
		if (gitService instanceof GitBaseService) {
			return ((GitBaseService) gitService).lastestTagName(gitInfo);
		} else {
			throw new UnsupportedOperationException(gitInfo.toString());
		}
	}

    /**
     * 从 payloads 中解析 MetadataDefinition，导入并返回 tagIdMap（旧ID → 新ID）。
     */
    private Map<String, String> importMetadataDefinitionsAndGetTagMap(
            Map<String, List<TaskUpAndLoadDto>> payloads, UserDetail user) {
        String metaDefFilename = ResourceType.getResourceName(ResourceType.METADATA_DEFINITION.name());
        List<TaskUpAndLoadDto> metaDefPayload = payloads.getOrDefault(metaDefFilename, Collections.emptyList());
        List<MetadataDefinitionDto> metadataDefinitions = new ArrayList<>();
        for (TaskUpAndLoadDto item : metaDefPayload) {
            if (StringUtils.isBlank(item.getJson())) continue;
            if (GroupConstants.METADATA_DEFINITION.equals(item.getCollectionName())) {
                MetadataDefinitionDto dto = JsonUtil.parseJsonUseJackson(item.getJson(), MetadataDefinitionDto.class);
                if (dto != null) metadataDefinitions.add(dto);
            }
        }
        if (metadataDefinitions.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<String, String> tagMap = metadataDefinitionService.batchImport(metadataDefinitions, user);
        log.info("Imported {} MetadataDefinition entries", metadataDefinitions.size());
        return tagMap != null ? tagMap : Collections.emptyMap();
    }

    protected void checkTags(Map<ResourceType, Map<String, ?>> resourceMapsByType,Map<String,String> tagMap){
        for (Map.Entry<ResourceType, Map<String, ?>> entry : resourceMapsByType.entrySet()) {
            if(ResourceType.hasTags(entry.getKey())){
                entry.getValue().values().forEach(object -> {
                    if (object instanceof TaskDto taskDto && CollectionUtils.isNotEmpty(taskDto.getListtags())){
                        taskDto.getListtags().stream().filter(tag -> tagMap.containsKey(tag.getId())).forEach(tag -> tag.setId(tagMap.get(tag.getId())));
                    }else if(object instanceof ModulesDto modulesDto && CollectionUtils.isNotEmpty(modulesDto.getListtags())){
                        modulesDto.getListtags().stream().filter(tag -> tagMap.containsKey(tag.getId())).forEach(tag -> tag.setId(tagMap.get(tag.getId())));
                    }else if (object instanceof DataSourceConnectionDto dataSourceConnectionDto && CollectionUtils.isNotEmpty(dataSourceConnectionDto.getListtags())){
                        dataSourceConnectionDto.getListtags().stream().filter(tag -> tagMap.containsKey(tag.get("id"))).forEach(tag -> tag.put("id",tagMap.get(tag.get("id"))));
                    }else if(object instanceof InspectDto inspectDto && CollectionUtils.isNotEmpty(inspectDto.getListtags())){
                        inspectDto.getListtags().stream().filter(tag -> tagMap.containsKey(tag.getId())).forEach(tag -> tag.setId(tagMap.get(tag.getId())));
                    }
                });
            }
        }



    }

    public Page<TaskWithGroupVo> getTasksWithGroupInfo(Filter filter, UserDetail userDetail) {
        Page<TaskDto> taskPage = taskService.find(filter, userDetail);
        List<TaskDto> tasks = taskPage.getItems();
        if (CollectionUtils.isEmpty(tasks)) {
            Page<TaskWithGroupVo> result = new Page<>();
            result.setTotal(taskPage.getTotal());
            result.setItems(Collections.emptyList());
            return result;
        }

        List<String> taskIds = tasks.stream()
                .filter(t -> t.getId() != null)
                .map(t -> t.getId().toHexString())
                .collect(Collectors.toList());

        Map<String, GroupInfoDto> taskIdToGroup = buildResourceIdToGroupMap(taskIds);

		List<TaskWithGroupVo> voList = tasks.stream().map(task -> {
			TaskWithGroupVo vo = BeanUtil.deepCloneWithJackson(task, TaskWithGroupVo.class);
			if (null == vo) {
				return null;
			}
			if (task.getId() != null) {
				GroupInfoDto group = taskIdToGroup.get(task.getId().toHexString());
				if (group != null) {
					vo.setGroupId(group.getId() != null ? group.getId().toHexString() : null);
					vo.setGroupName(group.getName());
				}
			}
			return vo;
		}).filter(Objects::nonNull).collect(Collectors.toList());

        Page<TaskWithGroupVo> result = new Page<>();
        result.setTotal(taskPage.getTotal());
        result.setItems(voList);
        return result;
    }

    @SuppressWarnings("unchecked")
    public Page<ModuleWithGroupVo> getApisWithGroupInfo(Filter filter, UserDetail userDetail) {
        Page rawPage = modulesService.findModules(filter, userDetail);
        List<?> items = rawPage.getItems();
        if (CollectionUtils.isEmpty(items)) {
            Page<ModuleWithGroupVo> result = new Page<>();
            result.setTotal(rawPage.getTotal());
            result.setItems(Collections.emptyList());
            return result;
        }

        // 单次遍历：cast + 收集 ID + 构建 VO 列表
        List<ModulesListVo> modules = new ArrayList<>(items.size());
        List<String> moduleIds = new ArrayList<>(items.size());
        for (Object item : items) {
            if (item instanceof ModulesListVo module) {
				modules.add(module);
                if (module.getId() != null) {
                    moduleIds.add(module.getId());
                }
            }
        }

        Map<String, GroupInfoDto> moduleIdToGroup = buildResourceIdToGroupMap(moduleIds);

        List<ModuleWithGroupVo> voList = new ArrayList<>(modules.size());
        for (ModulesListVo module : modules) {
            ModuleWithGroupVo vo = BeanUtil.deepCloneWithJackson(module, ModuleWithGroupVo.class);
			if (null == vo) {
				continue;
			}
            String id = module.getId();
            if (id != null) {
                GroupInfoDto group = moduleIdToGroup.get(id);
                if (group != null) {
                    vo.setGroupId(group.getId() != null ? group.getId().toHexString() : null);
                    vo.setGroupName(group.getName());
                }
            }
            voList.add(vo);
        }

        Page<ModuleWithGroupVo> result = new Page<>();
        result.setTotal(rawPage.getTotal());
        result.setItems(voList);
        return result;
    }

    private Map<String, GroupInfoDto> buildResourceIdToGroupMap(List<String> resourceIds) {
        if (CollectionUtils.isEmpty(resourceIds)) {
            return Collections.emptyMap();
        }
        // 转为 Set 避免内层 contains 的 O(n) 查找
        Set<String> resourceIdSet = new HashSet<>(resourceIds);
        Criteria criteria = Criteria.where("resourceItemList.id").in(resourceIdSet)
                .and("is_deleted").ne(true);
        // 只投影必要字段，减少 MongoDB 传输数据量
        Query query = new Query(criteria);
        query.fields().include("name").include("resourceItemList");
        List<GroupInfoDto> groups = findAll(query);
        Map<String, GroupInfoDto> map = new HashMap<>();
        if (CollectionUtils.isNotEmpty(groups)) {
            for (GroupInfoDto group : groups) {
                if (CollectionUtils.isNotEmpty(group.getResourceItemList())) {
                    for (ResourceItem item : group.getResourceItemList()) {
                        if (item != null && item.getId() != null && resourceIdSet.contains(item.getId())) {
                            map.put(item.getId(), group);
                        }
                    }
                }
            }
        }
        return map;
    }

}
