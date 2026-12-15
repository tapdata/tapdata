package com.tapdata.tm.modules.service;

import com.tapdata.tm.audit.AuditOperationFinisher;
import com.tapdata.tm.audit.AuditOutcome;
import com.tapdata.tm.audit.AuditAction;
import com.tapdata.tm.audit.AuditRequestContext;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.date.DateUtil;
import cn.hutool.extra.cglib.CglibUtil;
import com.deepoove.poi.XWPFTemplate;
import com.deepoove.poi.config.Configure;
import com.deepoove.poi.plugin.highlight.HighlightRenderPolicy;
import com.deepoove.poi.plugin.table.LoopRowTableRenderPolicy;
import com.deepoove.poi.plugin.toc.TOCRenderPolicy;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.tapdata.manager.common.utils.StringUtils;
import com.tapdata.tm.Settings.entity.Settings;
import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.apiCalls.entity.ApiCallEntity;
import com.tapdata.tm.apiCalls.service.ApiCallService;
import com.tapdata.tm.apicallminutestats.dto.ApiCallMinuteStatsDto;
import com.tapdata.tm.apicallminutestats.service.ApiCallMinuteStatsService;
import com.tapdata.tm.apicallstats.dto.ApiCallStatsDto;
import com.tapdata.tm.apicallstats.entity.ApiCallStatsEntity;
import com.tapdata.tm.apicallstats.service.ApiCallStatsService;
import com.tapdata.tm.application.dto.ApplicationDto;
import com.tapdata.tm.application.service.ApplicationService;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.TmPageable;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.base.field.BaseEntityFields;
import com.tapdata.tm.base.service.BaseService;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.schema.DataSourceDefinitionDto;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.schema.Tag;
import com.tapdata.tm.commons.task.dto.ImportModeEnum;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.commons.util.MetaDataBuilderUtils;
import com.tapdata.tm.config.ApplicationConfig;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.discovery.bean.DiscoveryFieldDto;
import com.tapdata.tm.ds.service.impl.DataSourceDefinitionService;
import com.tapdata.tm.ds.service.impl.DataSourceDefinitionServiceImpl;
import com.tapdata.tm.ds.service.impl.DataSourceService;
import com.tapdata.tm.file.service.FileService;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.module.dto.ModulesDto;
import com.tapdata.tm.module.dto.Param;
import com.tapdata.tm.module.dto.ServingIndex;
import com.tapdata.tm.module.dto.ServingIndexNormalizer;
import com.tapdata.tm.module.entity.Path;
import com.tapdata.tm.module.enums.ApiType;
import com.tapdata.tm.module.enums.ParamTypeEnum;
import com.tapdata.tm.modules.dto.PublishApi;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.modules.constant.ApiTypeEnum;
import com.tapdata.tm.modules.constant.ModuleStatusEnum;
import com.tapdata.tm.modules.dto.ApiView;
import com.tapdata.tm.modules.dto.ApiViewUtil;
import com.tapdata.tm.modules.dto.ModulesPermissionsDto;
import com.tapdata.tm.modules.dto.ModulesTagsDto;
import com.tapdata.tm.modules.dto.ModulesUpAndLoadDto;
import com.tapdata.tm.modules.entity.ModulesEntity;
import com.tapdata.tm.modules.entity.field.ModulesField;
import com.tapdata.tm.modules.param.ApiDetailParam;
import com.tapdata.tm.modules.param.UpdateEncryptionParam;
import com.tapdata.tm.modules.repository.ModulesRepository;
import com.tapdata.tm.modules.util.FieldTypeUtil;
import com.tapdata.tm.modules.util.MongoQueryValidator;
import com.tapdata.tm.modules.util.MongoUriUtil;
import com.tapdata.tm.modules.vo.ApiDefinitionVo;
import com.tapdata.tm.modules.vo.ApiDetailVo;
import com.tapdata.tm.modules.vo.ApiListVo;
import com.tapdata.tm.modules.vo.ConnectionVo;
import com.tapdata.tm.modules.vo.ModulesDetailVo;
import com.tapdata.tm.modules.vo.ModulesListVo;
import com.tapdata.tm.modules.vo.PreviewVo;
import com.tapdata.tm.modules.vo.RankListsVo;
import com.tapdata.tm.modules.vo.Source;
import com.tapdata.tm.module.dto.TextEncryption;
import com.tapdata.tm.system.api.dto.TextEncryptionRuleDto;
import com.tapdata.tm.system.api.service.TextEncryptionRuleService;
import com.tapdata.tm.worker.entity.field.WorkerField;
import com.tapdata.tm.worker.entity.field.WorkerType;
import com.tapdata.tm.task.bean.TaskUpAndLoadDto;
import com.tapdata.tm.utils.AES256Util;
import com.tapdata.tm.utils.EntityUtils;
import com.tapdata.tm.utils.FunctionUtils;
import com.tapdata.tm.utils.GZIPUtil;
import com.tapdata.tm.utils.MessageUtil;
import com.tapdata.tm.utils.MongoUtils;
import com.tapdata.tm.worker.dto.ApiServerStatus;
import com.tapdata.tm.worker.dto.ApiServerWorkerInfo;
import com.tapdata.tm.worker.dto.WorkerDto;
import com.tapdata.tm.worker.service.WorkerService;
import jakarta.servlet.http.HttpServletResponse;
import lombok.NonNull;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.BulkOperations;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.FindAndModifyOptions;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Service;
import org.springframework.web.multipart.MultipartFile;

import java.io.InputStream;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.StringJoiner;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.tapdata.tm.utils.DocumentUtils.getLong;

/**
 * @Author:
 * @Date: 2021/10/14
 * @Description:
 */
@Service
@Slf4j
@Setter(onMethod_ = {@Autowired})
public class ModulesService extends BaseService<ModulesDto, ModulesEntity, ObjectId, ModulesRepository> {
	private AuditOperationFinisher auditOperationFinisher;
	public static final String USER_ID = "user_id";
	public static final String MODULES_BASE_PATH_AND_VERSION_EXISTED = "Modules.BasePathAndVersion.Existed";
	private static final String URI = "uri";
	private static final String PROPERTIES = "properties";
	protected static final List<String> MASK_PROPERTIES = Arrays.asList("host", "uri", "database", "schema", "sid", "masterSlaveAddress", "sentinelAddress",
			"mqQueueString", "mqTopicString", "brokerURL", "mqUsername", "mqPassword", "nameSrvAddr", "ftpHost", "ftpUsername", "ftpPassword",
			"rawLogServerHost", "databaseName", "username", "user", "password", "sslPass");
	private ApplicationService applicationService;
	private DataSourceService dataSourceService;
	private MetadataInstancesService metadataInstancesService;
	@Autowired(required = false)
	private com.tapdata.tm.permissions.service.ObjectAccessGuard objectAccessGuard;
	/** TAP-12057 · P3-1：API 列表页导入这条腿也要落地服务型索引。 */
	private com.tapdata.tm.servingindex.ServingIndexLandingService servingIndexLandingService;
	private FileService fileService;
	private ApiCallService apiCallService;
	private DataSourceDefinitionService dataSourceDefinitionService;
	private ApiCallStatsService apiCallStatsService;
	private ApiCallMinuteStatsService apiCallMinuteStatsService;
	private ApplicationConfig config;
	private TextEncryptionRuleService textEncryptionRuleService;
	private WorkerService workerService;
	private SettingsService settingsService;
	MongoTemplate mongoOperations;

	public ModulesService(@NonNull ModulesRepository repository) {
		super(repository, ModulesDto.class, ModulesEntity.class);
	}

	private final Long oneMinuteMillSeconds = 1000L * 60;

	@Override
	protected void beforeSave(ModulesDto modules, UserDetail user) {
		if (CollectionUtils.isNotEmpty(modules.getPaths())) {
			modules.getPaths().forEach(path -> {
				if (CollectionUtils.isNotEmpty(path.getFields())) {
					path.setFields(path.getFields().stream().filter(Objects::nonNull).collect(Collectors.toList()));
				}
			});
		}
	}

	public Supplier<ModulesDto> dataPermissionFindById(ObjectId moduleId, com.tapdata.tm.base.dto.Field fields) {
		return () -> {
			if (null != fields) {
				fields.put(USER_ID, true);
				fields.put(DataPermissionHelper.FIELD_NAME, true);
			}
			return findById(moduleId, fields);
		};
	}


	public ModulesDetailVo findById(String id) {
		final ModulesDto modulesDto = findById(MongoUtils.toObjectId(id));
		parseTapType(modulesDto);
		modulesDto.withPathSettingIfNeed();
		transformStatusMsg(modulesDto);
		final ModulesDetailVo modulesDetailVo = BeanUtil.copyProperties(modulesDto, ModulesDetailVo.class);
		// TAP-12425：与 activeApis 保持同一套解析口径，datasource 优先、connection 兜底，
		// 这样历史导入写坏 connection 的 API 详情页仍能展示正确的连接。
		final ObjectId connection = resolveApiConnectionId(modulesDto);
		final String connectionId = connection == null ? null : connection.toHexString();
		Optional.ofNullable(connection)
				.map(connectionObjectId -> dataSourceService.findById(connectionObjectId))
				.ifPresent(dataSourceConnectionDto -> {
					dataSourceConnectionDto.setDatabase_password(null);
					dataSourceConnectionDto.setPlain_password(null);
					modulesDetailVo.setSource(dataSourceConnectionDto);
				});
		modulesDetailVo.setConnection(connectionId);
		return modulesDetailVo;
	}

	protected void parseTapType(List<ModulesDto> modulesDto) {
		if (CollectionUtils.isEmpty(modulesDto)) {
			return;
		}
		modulesDto.stream().filter(Objects::nonNull).forEach(this::parseTapType);
	}
	protected void parseTapType(ModulesDto modulesDto) {
		if (null == modulesDto) {
			return;
		}
		if (null != modulesDto.getPaths()) {
			modulesDto.getPaths().forEach(path -> {
				FieldTypeUtil.parseTapType(path.getFields());
				FieldTypeUtil.parseTapType(path.getAvailableQueryField());
				FieldTypeUtil.parseTapType(path.getRequiredQueryField());
			});
		}
		FieldTypeUtil.parseTapType(modulesDto.getFields());
	}

	public void updateParamEncryption(UpdateEncryptionParam param, UserDetail user) {
		if (StringUtils.isBlank(param.getApiId())) {
			throw new BizException("api.call.metric.process.id.required");
		}
		ObjectId apiId = MongoUtils.toObjectId(param.getApiId());
		if (apiId == null) {
			throw new BizException("api.call.metric.server.not.found", param.getApiId());
		}
		if (CollectionUtils.isEmpty(param.getPaths())) {
			log.debug("Not any update param encryption paths need to save, {}", param.getApiId());
			return;
		}
		repository.update(
				Query.query(Criteria.where(BaseEntityFields._ID.field()).is(apiId)),
				Update.update(ModulesField.PATHS.field(), param.getPaths()),
				user
		);
	}

    public Page findModules(Filter filter, UserDetail userDetail) {
        // 不需要设定 fields
        filter.setFields(null);
        Map<String, Object> where = filter.getWhere();
        Map<String, Object> notDeleteMap = new HashMap<>();
        notDeleteMap.put("$ne", true);
        where.put("is_deleted", notDeleteMap);

        String status = (String) where.getOrDefault("status", "");
        if ("all".equals(status)) {
            where.remove("status");
        }

        Page page = find(filter, userDetail);
        Optional.ofNullable(page.getItems())
                .ifPresent(items -> items.stream()
                        .filter(e -> e instanceof ModulesDto)
                        .forEach(e -> {
							transformStatusMsg((ModulesDto) e);
							((ModulesDto) e).withPathSettingIfNeed();
						}));
        parseTapType((List<ModulesDto>) page.getItems());
        String createUser = "";
        List<ModulesListVo> modulesListVoList = com.tapdata.tm.utils.BeanUtil.deepCloneList(page.getItems(), ModulesListVo.class);
        if (CollectionUtils.isNotEmpty(modulesListVoList)) {
            Set<ObjectId> connectionIds = modulesListVoList.stream()
                    .map(vo -> MongoUtils.toObjectId(vo.getConnectionId()))
                    .collect(Collectors.toSet());
            Map<String, DataSourceConnectionDto> connectionMap = new HashMap<>();
            if (!connectionIds.isEmpty()) {
                Query query = Query.query(Criteria.where("id").in(connectionIds));
                List<DataSourceConnectionDto> dataSourceConnectionDtoList = dataSourceService.findAll(query);
                connectionMap = dataSourceConnectionDtoList.stream()
                        .filter(Objects::nonNull)
                        .collect(Collectors.toMap(dto -> dto.getId().toString(), dto -> dto));
            }

            // 遍历设置 source 信息
            for (ModulesListVo modulesListVo : modulesListVoList) {
                String connectionId = modulesListVo.getConnectionId();
                DataSourceConnectionDto dataSourceConnectionDto = connectionMap.get(connectionId);
                if (connectionId != null && dataSourceConnectionDto != null) {
                    Source source = new Source(dataSourceConnectionDto.getDatabase_type(), dataSourceConnectionDto.getId().toString(), dataSourceConnectionDto.getName(), dataSourceConnectionDto.getStatus(), dataSourceConnectionDto.getPdkHash());
                    modulesListVo.setSource(source);
                }
                createUser = modulesListVo.getCreateUser() == null ? userDetail.getEmail() : modulesListVo.getCreateUser();
                modulesListVo.setUser(createUser);
            }
        }
        page.setItems(modulesListVoList);
        return page;
    }


	/**
	 * base+version 不能重复
	 *
	 * @param modulesDto
	 * @param userDetail
	 * @return
	 */
	@Override
	public ModulesDto save(ModulesDto modulesDto, UserDetail userDetail) {
//        if (findByName(modulesDto.getName()).size() > 0) {
//            throw new BizException("Modules.Name.Existed");
//        }
//        if (null == modulesDto.getDataSource()) {
//            throw new BizException("Modules.Connection.Null");
//        }
		if (ApiType.CUSTOMER_QUERY.getType().equals(modulesDto.getApiType())) {
			validCustomWhereIfNeed(modulesDto.getPaths());
		}
		if (nameExists(null, modulesDto.getName()))
			throw new BizException("Modules.Name.Existed");
		if (isBasePathAndVersionRepeat(modulesDto.getId(), modulesDto.getBasePath(), modulesDto.getApiVersion(), modulesDto.getPrefix())) {
			throw new BizException(MODULES_BASE_PATH_AND_VERSION_EXISTED, paths(modulesDto.getBasePath(), modulesDto.getApiVersion(), modulesDto.getPrefix()));
		}
		modulesDto.setConnection(MongoUtils.toObjectId(modulesDto.getDataSource()));
		modulesDto.setLastUpdAt(new Date());
		modulesDto.setCreateAt(new Date());
		//user表  admin@admin.com  的username 没有这个字段?
		modulesDto.setCreateUser(userDetail.getUsername());
		modulesDto.setLastUpdBy(userDetail.getUsername());
		if (StringUtils.isBlank(modulesDto.getStatus())) {
			modulesDto.setStatus(ModuleStatusEnum.GENERATING.getValue());
		}
		// TAP-12057 · P2-1：写入前确定性归一化 servingIndexes（排序 + 方向规范），避免 Module 全量 diff 抖动（ADR-0001）。
		modulesDto.setServingIndexes(ServingIndexNormalizer.normalize(modulesDto.getServingIndexes()));
		FieldTypeUtil.validCustomWhereIfNeed(modulesDto);
        removeStatusInfo(modulesDto);
		return super.save(modulesDto, userDetail);

	}

	protected void validCustomWhereIfNeed(List<Path> allPaths) {
		Optional.ofNullable(allPaths).ifPresent(paths -> {
			for (Path path : paths) {
				if (null != path.getFullCustomQuery() && path.getFullCustomQuery() && null != path.getCustomWhere()) {
					String customWhereJson = path.getCustomWhere();
					MongoQueryValidator.ValidationContext context = new MongoQueryValidator.ValidationContext(config.getApiMaxWhereDeep());
					JsonNode query = null;
					try {
						query = new ObjectMapper().readTree(customWhereJson);
					} catch (JsonProcessingException e) {
						throw new BizException("module.save.check.where", e.getMessage());
					}
					if (null != query) {
						MongoQueryValidator.checkWhere(query, context);
					}
				}
			}
		});
	}


	public ModulesDto updateModuleById(ModulesDto modulesDto, UserDetail userDetail) {
		if (ApiType.CUSTOMER_QUERY.getType().equals(modulesDto.getApiType())) {
			validCustomWhereIfNeed(modulesDto.getPaths());
		}
		Where where = new Where();
		where.put("id", modulesDto.getId().toString());

		Query query = new Query();
		ObjectId id = modulesDto.getId();
		if (id != null) {
			Criteria criteria = Criteria.where("_id").is(id);
			query.addCriteria(criteria);
		}
		//没有生成的接口 不能发布
		ModulesDto dto = findOne(query, userDetail);
		if (dto == null)
			throw new BizException("current module not exist");
		if (ModuleStatusEnum.ACTIVE.getValue().equals(modulesDto.getStatus()) && ModuleStatusEnum.GENERATING.getValue().equals(dto.getStatus()))
			throw new BizException("generating status can't release");
		//点击生成按钮 才校验(撤销发布等不校验)
		ModulesDto checkItem;
		if (ModuleStatusEnum.ACTIVE.getValue().equals(modulesDto.getStatus()) && ModuleStatusEnum.PENDING.getValue().equals(dto.getStatus())) {
			checkItem = dto;
		} else if (ModuleStatusEnum.PENDING.getValue().equals(modulesDto.getStatus()) && ModuleStatusEnum.ACTIVE.getValue().equals(dto.getStatus())) {
			checkItem = null;
		} else {
			checkItem = modulesDto;
		}
		checkModule(checkItem);
		// TAP-12057 · P2-1：更新链路同样归一化 servingIndexes（ADR-0001）。
		modulesDto.setServingIndexes(ServingIndexNormalizer.normalize(modulesDto.getServingIndexes()));
		FieldTypeUtil.validCustomWhereIfNeed(modulesDto);
        removeStatusInfo(modulesDto);
		AuditRequestContext auditContext = AuditRequestContext.current();
		boolean publish = ModuleStatusEnum.ACTIVE.getValue().equals(modulesDto.getStatus())
				&& ModuleStatusEnum.PENDING.getValue().equals(dto.getStatus());
		boolean unpublish = ModuleStatusEnum.PENDING.getValue().equals(modulesDto.getStatus())
				&& ModuleStatusEnum.ACTIVE.getValue().equals(dto.getStatus());
		if ((publish || unpublish) && auditContext != null && auditContext.inAuditedScope()
				&& StringUtils.isNotBlank(auditContext.getOperationId())) {
			return savePublishedConfiguration(modulesDto, userDetail, auditContext.getOperationId(), publish);
		}
		return super.upsertByWhere(where, modulesDto, userDetail);
	}

	private ModulesDto savePublishedConfiguration(ModulesDto modulesDto, UserDetail userDetail, String operationId, boolean publish) {
		modulesDto.setAuditPublishOperationId(publish ? operationId : null);
		beforeSave(modulesDto, userDetail);
		Query query = Query.query(Criteria.where("_id").is(modulesDto.getId())
				.and("status").is(publish ? ModuleStatusEnum.PENDING.getValue() : ModuleStatusEnum.ACTIVE.getValue()));
		repository.applyUserDetail(query, userDetail);
		Update update = repository.buildUpdateSet(convertToEntity(ModulesEntity.class, modulesDto), userDetail);
		if (!publish) update.unset("auditPublishOperationId");
		repository.beforeUpsert(update, userDetail);
		ModulesEntity previous = mongoOperations.findAndModify(query, update,
				FindAndModifyOptions.options().returnNew(false), ModulesEntity.class);
		if (previous == null) {
			throw new BizException("API status changed; refresh before publishing");
		}
		String oldOperationId = previous.getAuditPublishOperationId();
		if (auditOperationFinisher != null && StringUtils.isNotBlank(oldOperationId)
				&& !oldOperationId.equals(operationId)) {
			try {
				auditOperationFinisher.finishOperation("api", modulesDto.getId().toHexString(), modulesDto.getName(),
						AuditAction.API_PUBLISH, oldOperationId, AuditOutcome.FAILED,
						"Superseded by a later API configuration; final state was not confirmed");
			} catch (RuntimeException error) {
				log.warn("Failed to finish superseded API publish audit, id={}", modulesDto.getId(), error);
			}
		}
		return findOne(Query.query(Criteria.where("_id").is(modulesDto.getId())), userDetail);
	}

	protected void checkModule(ModulesDto dto) {
		if (null == dto) {
			return;
		}
		if (isBasePathAndVersionRepeat(dto.getId(), dto.getBasePath(), dto.getApiVersion(), dto.getPrefix())) {
			throw new BizException(MODULES_BASE_PATH_AND_VERSION_EXISTED, paths(dto.getBasePath(), dto.getApiVersion(), dto.getPrefix()));
		}
		boolean nameExists = nameExists(dto.getId(), dto.getName());
		if (nameExists) {
			throw new BizException("Modules.Name.Existed");
		}
		checkoutInputParamIsValid(dto);
	}

	protected String paths(String basePath, String version, String prefix) {
		StringJoiner joiner = new StringJoiner("/");
		if (StringUtils.isNotBlank(version)) {
			joiner.add(version);
		}
		if (StringUtils.isNotBlank(prefix)) {
			joiner.add(prefix);
		}
		if (StringUtils.isNotBlank(basePath)) {
			joiner.add(basePath);
		}
		return joiner.toString();
	}

	public List<ModulesDto> batchUpdateModuleByList(List<ModulesDto> modulesDtos, UserDetail userDetail) {
		List<ModulesDto> modulesDtoList = new ArrayList<>();
		modulesDtos.forEach((modulesDto -> {
			FieldTypeUtil.validCustomWhereIfNeed(modulesDto);
			modulesDtoList.add(updateModuleById(modulesDto, userDetail));
		}));
		return modulesDtoList;
	}


	/**
	 * 复制api
	 *
	 * @param id
	 * @param userDetail
	 * @return
	 */
	public ModulesDto copy(String id, UserDetail userDetail) {
		ModulesDto existedModulesDto = findById(MongoUtils.toObjectId(id));
		if (null == existedModulesDto) {
			throw new BizException("Modules.Not.Existed");
		}
		String copyName = existedModulesDto.getName() + "_Copy";
		String copyBasePath = existedModulesDto.getBasePath() + "_Copy";
		existedModulesDto.setId(null);
		existedModulesDto.setBasePath(copyBasePath);

		existedModulesDto.setName(copyName);
		existedModulesDto.setStatus(ModuleStatusEnum.PENDING.getValue());
		removeStatusInfo(existedModulesDto);
		save(existedModulesDto, userDetail);
		return existedModulesDto;
	}


	public Map getSchema(String id, UserDetail userDetail) {
		ModulesDto modulesDto = findById(MongoUtils.toObjectId(id), userDetail);
		if (null == modulesDto) {
			throw new BizException("Modules.Not.Existed");
		}
		Map retMap = new HashMap();
		retMap.put("fields", modulesDto.getFields());
		return retMap;
	}


	/**
	 * @deprecated
	 * */
	@Deprecated(since = "release-v4.13")
	public List<ModulesDto> findByName(String name) {
		Query query = Query.query(Criteria.where("name").is(name).and("is_deleted").ne(true));
		List<ModulesDto> modulesDtoList = findAll(query);
		modulesDtoList.forEach(ModulesDto::withPathSettingIfNeed);
		return modulesDtoList;
	}

	public boolean nameExists(ObjectId apiId, String name) {
		Query query = Query.query(Criteria.where(ModulesField.NAME.field()).is(name)
				.and(ModulesField.IS_DELETED.field()).ne(true));
		if (null != apiId) {
			query.addCriteria(Criteria.where(BaseEntityFields._ID.field()).ne(apiId));
		}
		return count(query) > 0L;
	}

	/**
	 * * upsert  0跳过已有数据  1 覆盖已有数据
	 *
	 * @param json
	 * @param upsert
	 * @param userDetail
	 * @param listTag
	 */
	public void importData(String json, String upsert, List<Tag> listTag, UserDetail userDetail) {
		Map map = JsonUtil.parseJson(json, Map.class);
		List<Map<String, Object>> data = (List) map.get("data");

		if (CollectionUtils.isNotEmpty(data)) {
			for (Map<String, Object> singleDataMap : data) {
				Query query = new Query();
				String id = singleDataMap.get("id").toString();
				singleDataMap.remove("id");
				if (StringUtils.isNotBlank(id)) {
					ModulesDto existedDto = findById(MongoUtils.toObjectId(id));
					Map existedPoperty = BeanUtil.beanToMap(existedDto);
					if ("0".equals(upsert)) {
//                        跳过已有数据,
						singleDataMap.forEach((key, value) ->
						{
							if (existedPoperty.containsKey(key)) {
								singleDataMap.put(key, existedPoperty.get(key));
							}
						});

					}
					query.addCriteria(Criteria.where("id").is(id));
				}
				ModulesDto newDto = new ModulesDto();
				for (String key : singleDataMap.keySet()) {
					if ("connection".equals(key)) {
						BeanUtil.setFieldValue(newDto, key, MongoUtils.toObjectId((String) singleDataMap.get(key)));
					} else if ("user_id".equals(key)) {
						BeanUtil.setFieldValue(newDto, key, MongoUtils.toObjectId((String) singleDataMap.get(key)));
					} else {
						BeanUtil.setFieldValue(newDto, key, singleDataMap.get(key));
					}

				}

				if (CollectionUtils.isNotEmpty(listTag)) {
					newDto.setListtags(listTag);
				}
				newDto.setIsDeleted(false);
				FieldTypeUtil.validCustomWhereIfNeed(newDto);
				removeStatusInfo(newDto);
				super.upsert(query, newDto, userDetail);
			}
		}
	}

	protected void removeStatusInfo(ModulesDto newDto) {
		newDto.setPublishStatus("");
	}

	protected void transformStatusMsg(ModulesDto modulesDto) {
		if (null == modulesDto) {
			return;
		}
		String key = modulesDto.getPublishStatus();
		if (StringUtils.isBlank(key)) {
			return;
		}
		modulesDto.setPublishStatus(MessageUtil.getMessage(key));
	}

	/**
	 * 查找已经发布的api
	 *
	 * @param userDetail
	 * @return
	 */
	public ApiDefinitionVo apiDefinition(UserDetail userDetail) {
		ApiDefinitionVo apiDefinitionVo = new ApiDefinitionVo();
		//查找已发布的api
		List<ModulesDto> apis = activeApis(apiDefinitionVo, userDetail);
		textEncryptionRule(apiDefinitionVo);
		apiDefinitionVo.setApiInfo(withUnPublishApi(apis));
		String clusterId = Optional.ofNullable(settingsService.getByKey("cluster")).map(Settings::getId).orElse("");
		apiDefinitionVo.setClusterId(clusterId);
		return apiDefinitionVo;
	}

	public ApiDefinitionVo simplifyApiInfo(ApiDefinitionVo infoVo) {
		List<?> apis = infoVo.getApis();
		if (null == apis) {
			infoVo.setApiInfo(new ArrayList<>());
			return infoVo;
		}
		List<PublishApi> simplify = new ArrayList<>();
		apis.forEach(api -> {
			if (api instanceof ModulesDto apiInfo) {
				PublishApi from = PublishApi.from(apiInfo);
				if (null != from) {
					from.setId(apiInfo.getId().toHexString());
					simplify.add(from);
				}
			}
		});
		infoVo.setApis(simplify);
		return infoVo;
	}

	void readSslPasswordIfNeed(DataSourceConnectionDto dataSourceConnectionDto) {
		Boolean ssl = dataSourceConnectionDto.getSsl();
		if (null == ssl || !ssl) {
			return;
		}
		Map<String, Object> config = dataSourceConnectionDto.getConfig();
		if (null == config || config.isEmpty()) {
			return;
		}
		Object sslPassObj = config.get("sslPass");
		if (null == sslPassObj) {
			return;
		}
		String sslPass = String.valueOf(sslPassObj);
		if (StringUtils.isNotBlank(sslPass)) {
			dataSourceConnectionDto.setSslPass(sslPass);
		}
	}

	protected List<ModulesDto> activeApis(ApiDefinitionVo apiDefinitionVo, UserDetail userDetail) {
		//find active api
		List<ModulesDto> apis = findAllActiveApi(ModuleStatusEnum.ACTIVE);
		if (CollectionUtils.isEmpty(apis)) {
			return new ArrayList<>();
		}
		List<ConnectionVo> connectionVos = new ArrayList<>();
		// TAP-12425：优先按 datasource 解析连接——API Server 也是按 datasource 匹配数据源的
		// （见 apiserver generators/tapDataCodeGenerator.js），而 connection 可能被历史导入写坏。
		// 两者都解析不出连接的 API 直接跳过，避免 groupingBy/toHexString 在 null 上抛 NPE 拖垮整个发布。
		Set<ObjectId> connections = new LinkedHashSet<>();
		List<ModulesDto> resolvableApis = new ArrayList<>();
		for (ModulesDto api : apis) {
			ObjectId connectionId = resolveApiConnectionId(api);
			if (connectionId == null) {
				log.warn("Api {}({}) has no resolvable connection, skip publishing it",
						api.getName(), api.getId());
				if (api.getId() != null && StringUtils.isNotBlank(api.getAuditPublishOperationId())) {
					updatePublishMsg(Map.of(api.getId().toHexString(), "Data source not found"),
							api.getAuditPublishOperationId());
				}
				continue;
			}
			api.setConnection(connectionId);
			connections.add(connectionId);
			resolvableApis.add(api);
		}
		if (connections.isEmpty()) {
			return new ArrayList<>();
		}
		apis = resolvableApis;
		Query query = Query.query(Criteria.where("id").in(connections));
		List<DataSourceConnectionDto> dataSourceConnectionDtoList = dataSourceService.findAll(query);
		List<String> databaseTypes = dataSourceConnectionDtoList.stream()
				.filter(Objects::nonNull)
				.map(DataSourceConnectionDto::getDatabase_type)
				.filter(StringUtils::isNotBlank)
				.distinct()
				.toList();
		List<DataSourceDefinitionDto> allDataSourceDefinition = new ArrayList<>();
		if (CollectionUtils.isNotEmpty(databaseTypes)) {
			Query queryByDatasourceType = DataSourceDefinitionServiceImpl.getQueryByDatasourceType(databaseTypes, userDetail);
			queryByDatasourceType.fields().include("type", PROPERTIES);
			allDataSourceDefinition = dataSourceDefinitionService.findAllDto(queryByDatasourceType, userDetail);
		}
		Map<String, Map<String, Object>> dataSourceDefinitionMap = allDataSourceDefinition.stream()
				.filter(Objects::nonNull)
				.collect(Collectors.toMap(
						DataSourceDefinitionDto::getType,
						DataSourceDefinitionDto::getProperties, (e1, e2) -> e1
				));
		//set API server key in api
		for (DataSourceConnectionDto dataSourceConnectionDto : dataSourceConnectionDtoList) {
			String connectionId = dataSourceConnectionDto.getId().toHexString();
			String databaseType = dataSourceConnectionDto.getDatabase_type();
			Map<String, Object> connectionConfig = dataSourceConnectionDto.getConfig();
			if (databaseType.toLowerCase(Locale.ROOT).contains("mongo")) {
				try {
					connectionConfig.put(URI, parseUri(connectionConfig));
				} catch (Exception e) {
					log.warn("Failed to parse mongo connection config: {}, connection id: {}", e.getMessage(), connectionId);
				}
			}
			readSslPasswordIfNeed(dataSourceConnectionDto);
			Map<String, Object> properties = dataSourceDefinitionMap.get(databaseType);
			if (properties != null) {
				LinkedHashMap<String, Object> connection = (LinkedHashMap<String, Object>) properties.get("connection");
				analyzeApiServerKey(dataSourceConnectionDto, connection, null);
			}
			ConnectionVo connectionVo = cn.hutool.core.bean.BeanUtil.copyProperties(dataSourceConnectionDto, ConnectionVo.class);
			if (null != connectionVo) {
				String plainPassword = AES256Util.Aes256Decode(connectionVo.getDatabase_password());
				connectionVo.setDatabase_password(plainPassword);
				if ("oracle".equalsIgnoreCase(databaseType) && "SID".equals(connectionConfig.get("thinType"))) {
					Optional.ofNullable(connectionConfig.get("sid"))
							.map(Object::toString)
							.ifPresent(connectionVo::setDatabase_name);
				}
				if (null == connectionVo.getDatabase_password()) {
					Optional.ofNullable(connectionConfig)
							.map(m -> m.get("password"))
							.map(String::valueOf)
							.ifPresent(connectionVo::setDatabase_password);
				}
			}
			connectionVos.add(connectionVo);
		}
		apiDefinitionVo.setConnections(connectionVos);
		apiDefinitionVo.setApis(apis);
		withEncryptionRule(apis);
		return apis;
	}

	/**
	 * TAP-12425：解析 API 实际指向的连接 _id，datasource 优先、connection 兜底。
	 *
	 * @return 解析不出时返回 null
	 */
	protected ObjectId resolveApiConnectionId(ModulesDto api) {
		if (null == api) {
			return null;
		}
		ObjectId fromDataSource = MongoUtils.toObjectId(api.getDataSource());
		return fromDataSource != null ? fromDataSource : api.getConnection();
	}

	protected String parseUri(Map<String, Object> connectionConfig) {
		Object isUri = connectionConfig.get("isUri");
		if (isUri instanceof Boolean uri && uri) {
			String uriChar = (String) connectionConfig.get(URI);
			return MongoUriUtil.uriByConnectionString(uriChar);
		}
		return MongoUriUtil.uriByParam(connectionConfig);
	}

	public List<ModulesDto> updatePublishMsg(List<ModulesDto> apis, Map<String, String> connectionIdAndStatusMsg) {
		if (null == connectionIdAndStatusMsg) {
			connectionIdAndStatusMsg = new HashMap<>();
		}
		Map<String, String> apiStatus = new HashMap<>();
		Map<String, String> finalConnectionIdAndStatusMsg = connectionIdAndStatusMsg;
		List<ModulesDto> finalApi = apis.stream()
				.filter(Objects::nonNull)
				.filter(api -> {
					boolean normal = !finalConnectionIdAndStatusMsg.containsKey(api.getConnection().toHexString());
					if (!normal) {
						apiStatus.put(api.getId().toHexString(), finalConnectionIdAndStatusMsg.get(api.getConnection().toHexString()));
					} else {
						apiStatus.put(api.getId().toHexString(), "");
					}
					return normal;
				})
				.toList();
		updatePublishMsg(apiStatus);
		return finalApi;
	}

	public void updatePublishMsg(Map<String, String> apiStatus) {
		updatePublishMsg(apiStatus, null);
	}

	public void updatePublishMsg(Map<String, String> apiStatus, String operationId) {
		if (org.springframework.util.CollectionUtils.isEmpty(apiStatus)) {
			return;
		}
		if (StringUtils.isBlank(operationId)) {
			bulkUpsert(apiStatus, this::buildDefaultQuery, this::buildDefaultUpdate);
		} else {
			apiStatus.forEach((id, msg) -> {
				Query query = Query.query(Criteria.where("_id").is(MongoUtils.toObjectId(id))
						.and("auditPublishOperationId").is(operationId)
						.and("status").is(ModuleStatusEnum.ACTIVE.getValue()));
				var result = mongoOperations.updateFirst(query, buildDefaultUpdate(msg), ModulesEntity.class);
				if (auditOperationFinisher != null) {
					boolean current = result.getMatchedCount() != 0;
					auditOperationFinisher.finishOperation("api", id, null, AuditAction.API_PUBLISH, operationId,
							current && org.apache.commons.lang3.StringUtils.isBlank(msg) ? AuditOutcome.SUCCESS : AuditOutcome.FAILED,
							current ? msg : "Superseded by a later API configuration; final state was not confirmed");
				}
			});
			return;
		}
		if (auditOperationFinisher != null) {
			// API Server 回报发布结果：空消息为发布成功，否则为失败原因
			apiStatus.forEach((id, msg) -> auditOperationFinisher.finishOperation("api", id, null,
					com.tapdata.tm.audit.AuditAction.API_PUBLISH, operationId,
					org.apache.commons.lang3.StringUtils.isBlank(msg) ? AuditOutcome.SUCCESS : AuditOutcome.FAILED, msg));
		}
	}

	protected void bulkUpsert(Map<String, String> entities,
						   Function<String, Query> queryBuilder,
						   Function<String, Update> updateBuilder) {
		try {
			BulkOperations bulkOps = mongoOperations.bulkOps(BulkOperations.BulkMode.ORDERED, ModulesEntity.class);
			entities.forEach((apiId, status) -> {
				Query query = queryBuilder.apply(apiId);
				Update update = updateBuilder.apply(status);
				bulkOps.upsert(query, update);
			});
			bulkOps.execute();
		} catch (Exception e) {
			log.error("bulkUpsert ServerUsageMetric error", e);
		}
	}

	private Query buildDefaultQuery(String apiId) {
		Criteria criteria = Criteria.where(BaseEntityFields._ID.field()).is(MongoUtils.toObjectId(apiId));
		return Query.query(criteria);
	}

	private Update buildDefaultUpdate(String msg) {
		Update update = new Update();
		update.set(ModulesField.PUBLISH_STATUS.field(), msg);
		return update;
	}

	public List<ApiDefinitionVo.ApiInfo> withUnPublishApi(List<ModulesDto> publishApis) {
		List<ApiDefinitionVo.ApiInfo> apiInfo = new ArrayList<>();
		append(apiInfo, publishApis, ModuleStatusEnum.ACTIVE);
		List<ModulesDto> apis = findAllActiveApi(ModuleStatusEnum.PENDING);
		append(apiInfo, apis, ModuleStatusEnum.PENDING);
		return apiInfo;
	}

	public void withEncryptionRule(List<ModulesDto> apis) {
		Set<String> ruleIds = new HashSet<>();
		apis.stream()
				.filter(Objects::nonNull)
				.map(ModulesDto::getPaths)
				.filter(CollectionUtils::isNotEmpty)
				.forEach(ps -> ps.stream()
						.filter(Objects::nonNull)
						.filter(p -> CollectionUtils.isNotEmpty(p.getParams()))
						.forEach(p -> p.getParams().stream()
								.map(Param::getTextEncryptionRuleIds)
								.filter(CollectionUtils::isNotEmpty)
								.forEach(ruleIds::addAll)));
		if (ruleIds.isEmpty()) {
			return;
		}
		List<TextEncryptionRuleDto> ruleDto = textEncryptionRuleService.getById(ruleIds);
		if (CollectionUtils.isEmpty(ruleDto)) {
			return;
		}
		Map<String, TextEncryption> textEncryptionMap = ruleDto.stream()
				.filter(Objects::nonNull)
				.filter(e -> Objects.nonNull(e.getId()))
				.collect(Collectors.toMap(e -> e.getId().toHexString(), this::toTextEncryption, (e1, e2) -> e2));
		apis.stream()
				.filter(Objects::nonNull)
				.map(ModulesDto::getPaths)
				.filter(CollectionUtils::isNotEmpty)
				.forEach(ps -> ps.stream()
						.filter(Objects::nonNull)
						.filter(p -> CollectionUtils.isNotEmpty(p.getParams()))
						.forEach(p -> p.getParams().forEach(param -> TextEncryption.textEncryptionFromId(param, textEncryptionMap))));
	}

	public TextEncryption toTextEncryption(TextEncryptionRuleDto from) {
		TextEncryption textEncryption = new TextEncryption();
		textEncryption.setId(from.getId().toHexString());
		textEncryption.setRegex(from.getRegex());
		textEncryption.setOutputChar(from.getOutputChar());
		textEncryption.setOutputType(from.getOutputType());
		textEncryption.setOutputCount(from.getOutputCount());
		return textEncryption;
	}

	public void append(List<ApiDefinitionVo.ApiInfo> apiInfo, List<ModulesDto> apis, ModuleStatusEnum status) {
		if (CollectionUtils.isEmpty(apis)) {
			return;
		}
		for (ModulesDto api : apis) {
			String hexString = api.getId().toHexString();
			ApiDefinitionVo.ApiInfo item = new ApiDefinitionVo.ApiInfo();
			item.setApiId(hexString);
			item.setName(api.getName());
			StringJoiner joiner = new StringJoiner("/");
			if (StringUtils.isNotBlank(api.getApiVersion())) {
				joiner.add(api.getApiVersion());
			}
			if (StringUtils.isNotBlank(api.getPrefix())) {
				joiner.add(api.getPrefix());
			}
			if (StringUtils.isNotBlank(api.getBasePath())) {
				joiner.add(api.getBasePath());
			}
			item.setUrl(joiner.toString());
			item.setPublish(status == ModuleStatusEnum.ACTIVE);
			item.setPathSetting(new HashMap<>());
			api.withPathSettingIfNeed();
			api.getPathSetting().forEach(p -> item.getPathSetting().put(p.getMethod(), p.getPath()));
			apiInfo.add(item);
		}
	}

	public List<ApiServerWorkerInfo> getApiWorkerInfo(String processId, Integer workerCount) 	{
		if (null == workerCount || workerCount <= 0) {
			return new ArrayList<>();
		}
		Criteria criteria = Criteria.where(WorkerField.DELETED.field()).ne(true);
		criteria.and(WorkerField.WORKER_TYPE.field()).is(WorkerType.API_SERVER.getType());
		criteria.and(WorkerField.PROCESS_ID.field()).is(processId);
		Query query = Query.query(criteria);
		query.limit(1);
		WorkerDto one = workerService.findOne(query);
		List<String> existsNames = new ArrayList<>(Optional.ofNullable(one)
				.map(WorkerDto::getWorkerStatus)
				.map(ApiServerStatus::getWorkers)
				.map(Map::values)
				.orElse(new ArrayList<>())
				.stream()
				.filter(Objects::nonNull)
				.map(ApiServerWorkerInfo::getName)
				.filter(StringUtils::isNotBlank)
				.distinct()
				.toList());
		List<ApiServerWorkerInfo> apiWorkerInfos = new ArrayList<>(Optional.ofNullable(one)
                .map(WorkerDto::getWorkerStatus)
                .map(ApiServerStatus::getWorkers)
                .map(Map::values)
                .orElse(new ArrayList<>())
                .stream()
                .sorted(Comparator.comparing(ApiServerWorkerInfo::getSort))
                .toList());
		int size = apiWorkerInfos.size();
		for (int index = 0; index < size; index++) {
			ApiServerWorkerInfo worker = apiWorkerInfos.get(index);
			if (StringUtils.isNotBlank(worker.getName())) {
				//Check if the name is duplicated
				for (int each = 0; each < index; each++) {
					ApiServerWorkerInfo eachOne = apiWorkerInfos.get(each);
					if (Objects.equals(eachOne.getName(), worker.getName())) {
						worker.setName(genericName(existsNames));
						break;
					}
				}
			} else {
                worker.setName(genericName(existsNames));
            }
            worker.setOid(Optional.ofNullable(worker.getOid()).orElse(new ObjectId().toHexString()));
            worker.setSort(worker.getSort());
			if (index < workerCount || worker.getTag() == 1) {
				worker.setTag(2);
			}
			if (worker.getTag() < 2) {
				worker.setTag(0);
			}
        }
		for (int i = size; i < workerCount; i++) {
			ApiServerWorkerInfo item = new ApiServerWorkerInfo();
			item.setName(genericName(existsNames));
			item.setSort(i);
			item.setOid(new ObjectId().toHexString());
			item.setTag(2);
			apiWorkerInfos.add(item);
		}
		Optional.ofNullable(one).ifPresent(info -> reUpdateWorkerInfo(info, apiWorkerInfos));
		apiWorkerInfos.stream()
				.filter(e -> org.apache.commons.lang3.StringUtils.isBlank(e.getOid()))
				.forEach(w -> w.setOid(new ObjectId().toHexString()));
		return apiWorkerInfos;
	}

	String genericName(List<String> existsNames) {
		String name = "Worker-1";
		int index = 1;
		try {
			if (existsNames.isEmpty()) {
				return name;
			}
			while (existsNames.contains(name)) {
				name = "Worker-" + index;
				index++;
			}
		} finally {
			existsNames.add(name);
		}
		return name;
	}

	void reUpdateWorkerInfo(WorkerDto one, List<ApiServerWorkerInfo> apiWorkerInfos) {
		Update update = new Update();
		Map<String, ApiServerWorkerInfo> infos = apiWorkerInfos.stream()
				.filter(e -> e.getTag() > 1)
				.collect(Collectors.toMap(ApiServerWorkerInfo::getOid, e -> e, (e1, e2) -> e2));
		update.set("worker_status.workers", infos);
		workerService.update(
				Query.query(Criteria.where("id").is(one.getId())),
				update);
	}

	protected void textEncryptionRule(ApiDefinitionVo apiDefinitionVo) {
		if (CollectionUtils.isEmpty(apiDefinitionVo.getApis())) {
			return;
		}
		final List<ModulesDto> apis = apiDefinitionVo.getApis();
		final Set<String> ids = new HashSet<>();
		for (ModulesDto api : apis) {
			for (Path path : api.getPaths()) {
				final List<Field> fields = path.getFields();
				Optional.ofNullable(fields)
						.ifPresent(value -> value.stream()
								.filter(Objects::nonNull)
								.filter(e -> CollectionUtils.isNotEmpty(e.getTextEncryptionRuleIds()))
								.forEach(e -> ids.addAll(e.getTextEncryptionRuleIds()))
						);
			}
		}
		if (ids.isEmpty()) {
			return;
		}
		final List<TextEncryptionRuleDto> rules = textEncryptionRuleService.getById(ids);
		final Map<String, TextEncryptionRuleDto> collect = rules.stream()
				.filter(Objects::nonNull)
				.filter(e -> Objects.nonNull(e.getId()))
				.collect(Collectors.toMap(e -> e.getId().toHexString(), e -> e, (e1, e2) -> e2));
		apiDefinitionVo.setTextEncryptionRules(collect);
	}

	public void analyzeApiServerKey(DataSourceConnectionDto dataSourceConnectionDto, LinkedHashMap connection, String parent) {
		LinkedList<LinkedHashMap> linkedList = new LinkedList<>();
		linkedList.offer((LinkedHashMap) connection.get("properties"));
		while (!linkedList.isEmpty()) {
			LinkedHashMap<String, Object> properties1 = linkedList.poll();
			if (null == properties1) {
				properties1 = new LinkedHashMap();
			}
			properties1.forEach((k, v) -> {
				LinkedHashMap<String, Object> v1 = (LinkedHashMap) v;
				String key = StringUtils.isBlank(parent) ? (String) k : parent + "." + k;
				if ("object".equals(((LinkedHashMap<?, ?>) v).get("type"))) {
					analyzeApiServerKey(dataSourceConnectionDto, v1, key);
				}
				String apiServerKey = (String) v1.get("apiServerKey");
				if (StringUtils.isNotBlank(apiServerKey) && !"Password".equals(v1.get("x-component"))) {
					setApiServerKey(dataSourceConnectionDto, key, apiServerKey);
				}
				LinkedHashMap<String, Object> properties = (LinkedHashMap) v1.get("properties");
				if (null != properties) {
					linkedList.offer(properties);
				}
			});
		}
	}

	protected void setApiServerKey(DataSourceConnectionDto dataSourceConnectionDto, String k, String apiServerKey) {
		Map<String, Object> config = dataSourceConnectionDto.getConfig();
		Object value = getValue(k, config);
		Class<? extends DataSourceConnectionDto> aClass = dataSourceConnectionDto.getClass();
		for (java.lang.reflect.Field declaredField : aClass.getDeclaredFields()) {
			declaredField.setAccessible(true);
			if (declaredField.getName().equals(apiServerKey)) {
				try {
					if (value == null) {
						continue;
					}
					if (declaredField.getType().equals(value.getClass())) {
						declaredField.set(dataSourceConnectionDto, value);
					} else {
						if (declaredField.getType().getName().contains("Integer") || value.getClass().getName().equals("String")) {
							declaredField.set(dataSourceConnectionDto, Integer.parseInt((String) value));
						} else if (declaredField.getType().getName().contains("String")) {
							declaredField.set(dataSourceConnectionDto, String.valueOf(value));
						}
					}
				} catch (IllegalAccessException e) {
					throw new BizException("System error");
				}
			}
		}
	}

	private Object getValue(String k, Map<String, Object> config) {
		if (k.contains(".")) {
			int i = k.indexOf(".");
			String key1 = k.substring(0, i);
			Map config1 = (Map) config.get(key1);
			String key2 = k.substring(i + 1);
			return getValue(key2, config1);

		} else if (null != config) {
			return config.get(k);
		} else {
			return null;
		}
	}

	public List<ModulesDto> getByCollectionName(String connection_id, String collectionName, UserDetail user) {
		if (connection_id != null) {
			Criteria criteria1 = Criteria.where("datasource").is(connection_id).and("tablename")
					.is(collectionName).and("status").is("active");
			List<ModulesDto> allDto = findAllDto(Query.query(criteria1), user);
			return allDto;
		}
		Criteria criteria = Criteria.where("tablename").is(collectionName).and("status").is("active");
		return findAllDto(Query.query(criteria), user);
	}

	//todo  公共库
     /* public ModulesDto apiPermission(UserDetail loginUser,ModulesDto modulesDto){
      if (modulesDto.getAccess_token()!=null){

      }
      }*/
	public Map<String, Object> getApiDocument(ObjectId id, UserDetail userDetail) {
		Query query = new Query();
		if (id != null) {
			Criteria criteria = Criteria.where("_id").is(id);
			query.addCriteria(criteria);
		}
		ModulesDto allDto = findOne(query, userDetail);
		Map<String, Object> map = new HashMap<>();
		map.put("name", allDto.getName());//getName
		map.put("status", allDto.getStatus());//getStatus
		map.put("format", "JSON");
		map.put("user", allDto.getUser());//getUser
		map.put("createUser", userDetail.getEmail());
		map.put("listtags", allDto.getListtags());//getListTags
		map.put("last_updated", allDto.getLast_updated());//getLast_updated
		map.put("apiVersion", allDto.getApiVersion());//getApiVersion
		map.put("basePath", allDto.getBasePath());
		map.put("paths", new ArrayList<>());//getBasePath
		//getPaths
		List<Field> fields = getFileds(allDto.getFields(), null, null);//getFields
		for (int i = 0; i < allDto.getPaths().size(); i++) {//getPaths
			Path pathObj = allDto.getPaths().get(i);//getPaths
			if ("defaultApi".equals(allDto.getApiType())) {//getApiType
				if ("create".equals(pathObj.getName())) {
					List<Map<String, Object>> paths = createApiDoc(pathObj, fields);
					for (Map<String, Object> path : paths) {
						map.put("paths", path);
					}
				} else if (Objects.equals(pathObj.getName(), "findById")) {
					List<Map<String, Object>> paths = findByIdDoc(pathObj, fields);
					for (Map<String, Object> path : paths) {
						map.put("paths", path);
					}
				} else if (Objects.equals(pathObj.getName(), "updateById")) {
					List<Map<String, Object>> paths = updateByIdDoc(pathObj, fields);
					for (Map<String, Object> path : paths) {
						map.put("paths", path);
					}
				} else if (Objects.equals(pathObj.getName(), "deleteById")) {
					List<Map<String, Object>> paths = deleteByIdDoc(pathObj, fields);
					for (Map<String, Object> path : paths) {
						map.put("paths", path);
					}
				} else if (Objects.equals(pathObj.getName(), "findPage")) {
					List<Map<String, Object>> paths = findByIdDoc(pathObj, fields);
					for (Map<String, Object> path : paths) {
						map.put("paths", path);
					}
				}
			} else if (Objects.equals(pathObj.getName(), "GET")) {
				List<Map<String, Object>> paths = custGetDoc(pathObj, fields);
				for (Map<String, Object> path : paths) {
					map.put("paths", path);
				}
			}
		}
		return map;

	}

	public List<Map<String, Object>> findByIdDoc(Path pathObj, List<Field> fields) {
		List<Map<String, Object>> list = new ArrayList<>();
		Map<String, Object> map = new HashMap<>();
		map.put("method", "GET");
		map.put("path", pathObj.getPath());
		map.put(TAG.DESCRIPTION, "Get record by ID");
		Map responseFields = JsonUtil.parseJson("{'field_name':'_id','field_type':'String','required':'否','example':''}", Map.class);
		map.put("requestFields", "{'field_name':'id','field_type':'String','required':'是','example':'5edf26e662a932388458f153'}");
		map.put("responseFields", responseFields);
		map.put("requestExample", "http://127.0.0.1:3080" + pathObj.getPath());
		map.put("responseExample", getExample((List<Field>) map.get("responseFields")));
		list.add(map);
		return list;
	}

	public List<Map<String, Object>> custGetDoc(Path pathObj, List<Field> fields) {
		List<Map<String, Object>> list = new ArrayList<>();
		Map<String, Object> map = new HashMap<>();
		map.put("method", "GET");
		map.put("path", pathObj.getPath());
		map.put(TAG.DESCRIPTION, "Paging records");
		map.put("requestFields", getFileds(fields, (Path) pathObj.getAvailableQueryField(), (Path) pathObj.getRequiredQueryField()));
		map.put("responseFields", getFileds(pathObj.getFields(), (Path) pathObj.getAvailableQueryField(), (Path) pathObj.getRequiredQueryField()));
		map.put("requestExample", "URL:http://127.0.0.1:3080" + pathObj.getPath() + "?filter={\"limit\":10,\"skip\"=50，\"where\":{\"property\":{\"operator\":value}}}");
		map.put("responseExample", "[\\n\" +\n" +
				"\t\t\tgetExample(obj.responseFields)+\n" +
				"\t\t\t\"]");
		list.add(map);
		Map<String, Object> map1 = new HashMap<>();
		map1.put("method", "POST");
		map1.put("path", pathObj.getPath());
		map1.put(TAG.DESCRIPTION, "Paging records");
		map1.put("requestFields", getFileds(fields, (Path) pathObj.getAvailableQueryField(), (Path) pathObj.getRequiredQueryField()));
		map1.put("requestExample", "URL:http://127.0.0.1:3080" + pathObj.getPath() + "\\nbody:\\n{filter:{\"limit\":10,\"skip\"=50，\"where\":{\"property\":{\"operator\":value}}}}");
		map1.put("responseExample", "[\\n\" +\n" +
				"\t\t\tgetExample(obj1.responseFields)+\n" +
				"\t\t\t\"]");
		list.add(map1);
		return list;
	}

	public List<Map<String, Object>> findPageDoc(Path pathObj, List<Field> fields) {
		List<Map<String, Object>> list = new ArrayList<>();
		Map<String, Object> map = new HashMap<>();
		map.put("method", "GET");
		map.put("path", pathObj.getPath());
		map.put(TAG.DESCRIPTION, "Paging records");
		map.put("requestFields", "{'field_name':'limit','field_type':'int','required':'是','example':'10'},{'field_name':'skip','field_type':'int','required':'是','example':'50'},\n" +
				"\t\t\t{'field_name':'where','field_type':'Object','required':'否','example':'{\"where\":{\"property\":value}}'");
		Map responseFields = JsonUtil.parseJson("{'field_name':'_id','field_type':'String','required':'否','example':''}", Map.class);
		map.put("responseFields", responseFields);
		map.put("requestExample", "URL:http://127.0.0.1:3080" + pathObj.getPath() + "/find?filter={\"limit\":10,\"skip\"=50，\"where\":{\"property\":{\"operator\":value}}}");
		map.put("responseExample", "[\\n\" +\n" +
				"\t\t\tgetExample(obj.responseFields)+\n" +
				"\t\t\t\"]\"");
		list.add(map);
		Map<String, Object> map1 = new HashMap<>();
		map1.put("method", "POST");
		map1.put("path", pathObj.getPath() + "/find");
		map1.put(TAG.DESCRIPTION, "Paging records");
		map1.put("requestFields", "{'field_name':'limit','field_type':'int','required':'是','example':'10'},\n" +
				"\t\t\t{'field_name':'skip','field_type':'int','required':'是','example':'50'},\n" +
				"\t\t\t{'field_name':'where','field_type':'Object','required':'否','example':'{\"where\":{\"property\":value}}'}");
		map1.put("responseFields", responseFields);
		map1.put("requestExample", "URL:http://127.0.0.1:3080" + pathObj.getPath() + "\\nbody:\\n{filter:{\"limit\":10,\"skip\"=50，\"where\":{\"property\":{\"operator\":value}}}}");
		map1.put("responseExample", "[\\n\" +\n" +
				"\t\t\tgetExample(obj1.responseFields)+\n" +
				"\t\t\t\"]");
		list.add(map1);
		return list;
	}

	public List<Map<String, Object>> updateByIdDoc(Path pathObj, List<Field> fields) {
		List<Map<String, Object>> list = new ArrayList<>();
		Map<String, Object> map = new HashMap<>();
		map.put("method", "POST");
		map.put("path", pathObj.getPath());
		map.put(TAG.DESCRIPTION, "Update by ID");
		map.put("requestFields", getFileds(fields, null, null));
		map.put("responseFields", new ArrayList<>());
		map.put("requestExample", "URL:http://127.0.0.1:3080" + pathObj.getPath() + "\n" + "Body:\n" + getExample((List<Field>) map.get("requestFields")));
		map.put("responseExample", "{\n" + "'204':{\n" + "description: 'CAR_CUSTOMER PATCH success',\n" + "},\n" + "}");
		list.add(map);
		Map<String, Object> map1 = new HashMap<>();
		map1.put("method", "PATCH");
		map1.put("path", pathObj.getPath());
		map1.put(TAG.DESCRIPTION, "Update by ID");
		map1.put("requestFields", getFileds(fields, null, null));
		map1.put("responseFields", new ArrayList<>());
		map1.put("requestExample", "URL:http://127.0.0.1:3080" + pathObj.getPath() + "\n" + "Body:\n" + getExample((List<Field>) map1.get("requestFields")));
		map1.put("responseExample", "{\n" + "'204':{\n" + "description: 'CAR_CUSTOMER PATCH success',\n" + "},\n" + "}");
		list.add(map1);
		Map<String, Object> map2 = new HashMap<>();
		map2.put("method", "PATCH");
		map2.put("path", pathObj.getPath().split("\\{", 0));
		map2.put(TAG.DESCRIPTION, "update all match document with where");
		map2.put("requestFields", getFileds(fields, null, null));
		map2.put("responseFields", new ArrayList<>());
		map2.put("requestExample", "http://127.0.0.1:3080" + pathObj.getPath().split("\\{", 0) + "?filter={\"where\":{\"property\":value\")\n" + "Body:\n" + getExample((List<Field>) map1.get("requestFields")));
		map2.put("responseExample", "{\n" +
				"            '204': {\n" +
				"              description: 'CAR_CUSTOMER PATCH success',\n" +
				"            },\n" +
				"}");
		list.add(map2);
		return list;
	}

	public List<Map<String, Object>> deleteByIdDoc(Path pathObj, List<Field> fields) {
		List<Map<String, Object>> list = new ArrayList<>();
		Map<String, Object> map = new HashMap<>();
		map.put("method", "GET");
		map.put("path", pathObj.getPath() + "/delete");
		map.put(TAG.DESCRIPTION, "Delete by ID");
		map.put("requestFields", "{'field_name':'id','field_type':'String','required':'是','example':'5edf26e662a932388458f153'}");
		map.put("responseFields", new ArrayList<>());
		map.put("requestExample", "http://127.0.0.1:3080" + pathObj.getPath());
		map.put("responseExample", "{\n" +
				"            '204': {\n" +
				"              description: 'CAR_CUSTOMER DELETE success',\n" +
				"            },\n" +
				"}");
		list.add(map);
		Map<String, Object> map1 = new HashMap<>();
		map1.put("method", "DELETE");
		map1.put("path", pathObj.getPath());
		map1.put(TAG.DESCRIPTION, "Delete all match document with where");
		map1.put("requestFields", "{'field_name':'id','field_type':'String','required':'是','example':'5edf26e662a932388458f153'}");
		map1.put("responseFields", new ArrayList<>());
		map1.put("requestExample", "http://127.0.0.1:3080" + pathObj.getPath());
		map1.put("responseExample", "{\n" +
				"            '204': {\n" +
				"              description: 'CAR_CUSTOMER DELETE success',\n" +
				"            },\n" +
				"}");
		list.add(map1);
		Map<String, Object> map2 = new HashMap<>();
		map2.put("method", "DELETE");
		map2.put("path", pathObj.getPath().split("\\{", 0));
		map2.put(TAG.DESCRIPTION, "Delete all match document with where");
		map2.put("requestFields", "{'field_name':'where','field_type':'object','required':'是','example':''}");
		map2.put("responseFields", new ArrayList<>());
		map2.put("requestExample", "http://127.0.0.1:3080" + pathObj.getPath().split("\\{", 0) + "?filter={\"where\":{\"property\":value\")");
		map2.put("responseExample", "{\n" +
				"            '204': {\n" +
				"              description: 'CAR_CUSTOMER DELETE success',\n" +
				"            },\n" +
				"}");
		list.add(map2);
		return list;
	}


	public List<Field> getFileds(List<Field> fields, Path availableQueryField, Path requiredQueryField) {
		List obj = availableQueryField != null ? (List) availableQueryField : new ArrayList<>();
		List obj1 = requiredQueryField != null ? (List) requiredQueryField : new ArrayList<>();
		List<Field> newField = new ArrayList<>();
		for (Field field : fields) {
			if (!Objects.equals(field.getFieldName(), "id") && (field.getVisible() == null || field.getVisible()) && obj.size() == 0 || obj.contains(field.getFieldName())) {
				String required = obj1.contains(field.getFieldName()) ? "是" : "否";
				Field field1 = new Field();
        /*map.put("field_name",field.getFieldName());
        map.put("field_type",StringUtils.isEmpty(field.getJavaType())||StringUtils.isEmpty(field.getField_type()));
        map.put("required",required);
        map.put("example","");*/
				field1.setFieldName(field.getFieldName());
				field1.setField_type(StringUtils.isNotBlank(field.getJavaType()) ? field.getJavaType() : field.getField_type());
				field1.setRequired(required);
				field1.setExample("");
				FieldTypeUtil.parseTapType(field1);
				newField.add(field1);
			}
		}
		return newField;
	}


	public List<Map<String, Object>> createApiDoc(Path pathObj, List<Field> fields) {
		List<Map<String, Object>> list = new ArrayList<>();
		Map<String, Object> map = new HashMap<>();
		map.put("method", "POST");
		map.put("path", pathObj.getPath());
		map.put(TAG.DESCRIPTION, "Use this interface to create new data");
		map.put("requestFields", fields);
		Map responseFields = JsonUtil.parseJson("{'field_name':'_id','field_type':'String','required':'否','example':''}", Map.class);
		map.put("responseFields", responseFields);
		map.put("requestExample", getExample(fields));
		map.put("responseExample", getExample(fields));
		list.add(map);
		Map<String, Object> map1 = new HashMap<>();
		map1.put("method", "POST");
		map1.put("path", pathObj.getPath() + "/batch");
		map1.put(TAG.DESCRIPTION, "Batch import excel records");
		Map<String, Object> objectMap = new HashMap<>();
		objectMap.put("field_name", "total");
		objectMap.put("field_type", "int");
		objectMap.put("required", "否");
		objectMap.put("example", "0");
		List<Map<String, Object>> object = new ArrayList<>();
		map.put("responseFields", object.add(objectMap));
		map1.put("requestExample", "use multipart/form-data upload xlsx file.");
		map1.put("responseExample", "{\n' + '  'total': 0,\n' + '}");
		list.add(map1);
		Map<String, Object> map2 = new HashMap<>();
		map2.put("method", "GET");
		map2.put("path", pathObj.getPath() + "/batch");
		map2.put(TAG.DESCRIPTION, "Download batch import excel template");
		map2.put("requestFields", new ArrayList<>());
		map2.put("responseFields", new ArrayList<>());
		map2.put("requestExample", "Parameters\nNo parameters");
		map2.put("responseExample", "content: {'application/octet-stream': {}}");
		list.add(map2);
		return list;
	}

	public String getExample(List<Field> fields) {
		Map<String, Object> map = new HashMap<>();
		String str = "{";
		for (Field field : fields) {
			map.put(field.getFieldName(), "");
			str = str + "\n " + field.getFieldName() + " : " + field.getField_type() + ",";
		}
		str = str.substring(0, str.length() - 1);
		str = str + "}";
		return str;
	}


	public List<ModulesDto> findAllActiveApi(ModuleStatusEnum moduleStatusEnum) {
		if (null == moduleStatusEnum) {
			return new ArrayList<>();
		}
		final Query query = Query.query(Criteria.where("status").is(moduleStatusEnum.getValue())
				.and("is_deleted").ne(true));
		final List<ModulesDto> modulesDtoList = Optional.ofNullable(findAll(query)).orElse(new ArrayList<>());
		modulesDtoList.forEach(ModulesDto::withPathSettingIfNeed);
		return modulesDtoList;
	}

	/**
	 * basePath+version+prefix 不能重复
	 */
	protected boolean isBasePathAndVersionRepeat(ObjectId id, String basepath, String apiVersion, String prefix) {
		Query query = Query.query(Criteria.where("is_deleted").ne(true));
		query.addCriteria(Criteria.where("basePath").is(basepath));
		query.addCriteria(Criteria.where("apiVersion").is(apiVersion));
		query.addCriteria(Criteria.where("prefix").is(prefix));
		Optional.ofNullable(id).ifPresent(oId -> query.addCriteria(Criteria.where("_id").ne(oId)));
		long count = count(query);
		return count > 0L;
	}

	public PreviewVo preview(UserDetail userDetail) {
		PreviewVo previewVo = new PreviewVo();
		if (null == userDetail) {
			return previewVo;
		}
		String userId = userDetail.getUserId();
		if (StringUtils.isBlank(userId)) {
			return previewVo;
		}
		ApiCallStatsDto apiCallStatsDto = apiCallStatsService.aggregateByUserId(userDetail.isRoot() ? "" : userId);
		Query query = Query.query(Criteria.where("is_deleted").ne(true));
		if (!userDetail.isRoot()) {
			query.addCriteria(Criteria.where("user_id").is(userId));
		}
		previewVo.setTotalCount(count(query));
		previewVo.setVisitTotalCount(apiCallStatsDto.getCallTotalCount());
		previewVo.setTransmitTotal(apiCallStatsDto.getTransferDataTotalBytes());
		previewVo.setWarningApiCount(apiCallStatsDto.getAlarmApiTotalCount());
		previewVo.setWarningVisitTotalCount(apiCallStatsDto.getCallAlarmTotalCount());
		previewVo.setVisitTotalLine(apiCallStatsDto.getResponseDataRowTotalCount());
		previewVo.setLastUpdAt(null != apiCallStatsDto.getLastUpdAt() ? apiCallStatsDto.getLastUpdAt().getTime() : 0L);
		return previewVo;
	}

	public List<ModulesDto> getByUserId(String userId) {
		Query query = Query.query(Criteria.where("is_deleted").ne(true).and("user_id").is(userId));
		List<ModulesDto> modulesDtoList = findAll(query);
		return modulesDtoList;
	}

    /**
     * type
     * failRate  失败排行榜   ；
     * latency     响应时间排行榜
     *
     * @param filter
     * @return
     */
    public RankListsVo rankLists(Filter filter, UserDetail userDetail) {
        String order = (String) (filter.getOrder() == null ? "DESC" : filter.getOrder());
        String type = (String) filter.getWhere().getOrDefault("type", "failRate");
		switch (type) {
			case "responseTime":
				type = "maxResponseTime";
				break;
			case "failRate":
				type = "accessFailureRate";
				break;
			default:
				break;
		}
        RankListsVo rankListsVo = new RankListsVo();

		Query query = new Query();
		if (!userDetail.isRoot()) {
			if (objectAccessGuard != null) {
				List<String> visibleModuleIds = objectAccessGuard.findAllVisibleModuleIds(userDetail);
				if (CollectionUtils.isEmpty(visibleModuleIds)) {
					rankListsVo.setTotal(0L);
					rankListsVo.setItems(new ArrayList<>());
					return rankListsVo;
				}
				query.addCriteria(Criteria.where("moduleId").in(visibleModuleIds));
			} else {
				query.addCriteria(Criteria.where("user_id").is(userDetail.getUserId()));
			}
		}
		Long total = apiCallStatsService.count(query);
		query.fields().include("moduleId", type);
		if ("DESC".equals(order)) {
			query.with(Sort.by(type).descending());

		} else if ("ASC".equals(order)) {
			query.with(Sort.by(type).ascending());
		}
		TmPageable tmPageable = filterToTmPageable(filter);
		List<ApiCallStatsDto> apiCallStatsDtoList = apiCallStatsService.findAll(query.with(tmPageable));
		List<ObjectId> moduleIds = apiCallStatsDtoList.stream().map(acs -> new ObjectId(acs.getModuleId())).collect(Collectors.toList());
		List<ModulesDto> modulesDtoList = findAll(Query.query(Criteria.where("id").in(moduleIds)));

		List<Map<String, Object>> list = new ArrayList<>();
		String finalType = type;
		apiCallStatsDtoList.forEach(apiCallStatsDto -> {
			Map<String, Object> map = new HashMap<>();
			Object value = BeanUtil.getProperty(apiCallStatsDto, finalType) == null ? 0L : BeanUtil.getProperty(apiCallStatsDto, finalType);
			AtomicReference<String> name = new AtomicReference<>("");
			modulesDtoList.stream().filter(modulesDto -> apiCallStatsDto.getModuleId().equals(modulesDto.getId().toString())).findFirst().ifPresent(modulesDto -> name.set(modulesDto.getName()));
			map.put(name.get(), value);
			list.add(map);
		});

		rankListsVo.setItems(list);
		rankListsVo.setTotal(total);
		return rankListsVo;
	}


	public Page<ApiListVo> apiList(Filter filter, UserDetail userDetail) {
		Page<ApiListVo> page = new Page<>(0L, new ArrayList<>());
		String apiCallStatsCollectionName;
		try {
			apiCallStatsCollectionName = EntityUtils.documentAnnotationValue(ApiCallStatsEntity.class);
		} catch (Exception e) {
			throw new BizException("Get ApiCallStatsEntity's collection name failed", e);
		}
		MongoCollection<Document> apiCallStatsCollection = repository.getMongoOperations().getCollection(apiCallStatsCollectionName);
		List<Document> pipeline = new ArrayList<>();
		pipeline.add(new Document("$project", new Document("moduleId", new Document("$toObjectId", "$moduleId"))
				.append("responseDataRowTotalCount", 1)
				.append("callTotalCount", 1)
				.append("transferDataTotalBytes", 1)
				.append("clientIds", 1)
		));
		pipeline.add(new Document("$lookup", new Document("from", "Modules")
				.append("let", new Document("moduleId", "$moduleId"))
				.append("pipeline", Arrays.asList(
						new Document("$project", new Document("_id", 1).append("name", 1).append("status", 1).append("user_id", 1).append("createTime", 1)),
						new Document("$match", new Document("$expr", new Document("$eq", Arrays.asList("$_id", "$$moduleId"))))
				))
				.append("as", "modules")
		));
		pipeline.add(new Document("$unwind", new Document("path", "$modules")));
		Where where = filter.getWhere();
		Document authMatch = new Document();
		if (!userDetail.isRoot()) {
			if (objectAccessGuard != null) {
				List<ObjectId> visibleObjectIds = objectAccessGuard.findAllVisibleModuleIds(userDetail).stream()
						.map(MongoUtils::toObjectId)
						.filter(Objects::nonNull)
						.collect(Collectors.toList());
				if (visibleObjectIds.isEmpty()) {
					return Page.empty();
				}
				authMatch.append("modules._id", new Document("$in", visibleObjectIds));
			} else {
				authMatch.append("modules.user_id", userDetail.getUserId());
			}
		}
		if (!authMatch.isEmpty()) {
			pipeline.add(new Document("$match", authMatch));
		}
		Document clientMatch = new Document();
		if (where != null) {
			where.forEach((k, v) -> {
				if ("clientId".equals(k)) {
					clientMatch.append("clientIds", v);
				} else {
					clientMatch.append("modules." + k, v);
				}
			});
		}
		if (!clientMatch.isEmpty()) {
			pipeline.add(new Document("$match", clientMatch));
		}
		List<Document> itemPipeline = new ArrayList<>();
		Object order = filter.getOrder();
		Document sortDoc = new Document();
		if (order instanceof String) {
			String[] split1 = ((String) order).split(",");
			for (String s : split1) {
				String[] split2 = s.trim().split(" ");
				if (split2.length != 2) {
					continue;
				}
				sortDoc.put("modules." + split2[0], "ASC".equals(split2[1]) ? 1 : -1);
			}
		}
		if (!sortDoc.isEmpty()) {
			itemPipeline.add(new Document("$sort", sortDoc));
		}
		int skip = filter.getSkip();
		if (skip > 0) {
			itemPipeline.add(new Document("$skip", skip));
		}
		int limit = filter.getLimit();
		if (limit > 0) {
			itemPipeline.add(new Document("$limit", limit));
		}
		Document facet = new Document("total", Arrays.asList(new Document("$group", new Document("_id", null).append("total", new Document("$sum", 1)))))
				.append("items", itemPipeline);
		pipeline.add(new Document("$facet", facet));
		long startMs = System.currentTimeMillis();
		try (
				MongoCursor<Document> iterator = apiCallStatsCollection.aggregate(pipeline).allowDiskUse(true).iterator()
		) {
			if (iterator.hasNext()) {
				Document doc = iterator.next();
				long cost = System.currentTimeMillis() - startMs;
				if (log.isDebugEnabled()) {
					StringBuilder pipelineStr = new StringBuilder();
					pipeline.forEach(p -> pipelineStr.append(p.toJson()).append(System.lineSeparator()));
					log.debug("Execute aggregate on ApiCallStats collection, pipeline: {}, cost: {} ms, result: {}", pipelineStr, cost, doc.toJson());
				}
				List<?> tempList;
				Object total = doc.get("total");
				if (total instanceof List) {
					tempList = (List<?>) total;
					if (!tempList.isEmpty()) {
						page.setTotal(getLong((Document) tempList.get(0), "total"));
					}
				}
				Object items = doc.get("items");
				if (items instanceof List) {
					tempList = (List<?>) items;
					if (!tempList.isEmpty()) {
						for (Object o : tempList) {
							if (!(o instanceof Document)) {
								continue;
							}
							Document item = (Document) o;
							Object modules = item.get("modules");
							if (!(modules instanceof Document)) {
								continue;
							}
							ApiListVo apiListVo = new ApiListVo();
							apiListVo.setId(((Document) modules).getObjectId("_id").toString());
							apiListVo.setName(((Document)modules).getString("name"));
							apiListVo.setStatus(((Document) modules).getString("status"));
							apiListVo.setVisitLine(getLong(item, "responseDataRowTotalCount"));
							apiListVo.setVisitCount(getLong(item, "callTotalCount"));
							apiListVo.setTransitQuantity(getLong(item, "transferDataTotalBytes"));
							page.getItems().add(apiListVo);
						}
					}
				}
			}
		}
		return page;
	}

	/**
	 * 时间间隔  （可选5分钟、10分钟、30分钟、60分钟））
	 * "type":    "visitTotalLine",       可选值：visitTotalLine (访问行数),
	 * timeConsuming（耗时），
	 * speed（传输速率）
	 * latency（响应时间）
	 *
	 * @param apiDetailParam
	 * @return
	 */
	public ApiDetailVo apiDetail(ApiDetailParam apiDetailParam) {
		ApiDetailVo apiDetailVo = new ApiDetailVo();
		ApiCallStatsDto apiCallStatsDto = apiCallStatsService.findOne(Query.query(Criteria.where("moduleId").is(apiDetailParam.getId())));
		if (null != apiCallStatsDto) {
			apiDetailVo.setVisitTotalCount(apiCallStatsDto.getCallTotalCount());
			//传输的数据量
			apiDetailVo.setVisitQuantity(apiCallStatsDto.getTransferDataTotalBytes());
			// 总的响应时间
			Long totalLatency = apiCallStatsDto.getTotalResponseTime();
			// 传输速率
			if (totalLatency > 0L) {
				apiDetailVo.setSpeed(BigDecimal.valueOf(apiCallStatsDto.getTransferDataTotalBytes()).divide(BigDecimal.valueOf(totalLatency), 2, RoundingMode.HALF_UP).multiply(BigDecimal.valueOf(1000)).doubleValue());
			}
			Query lastApiCallQuery = Query.query(Criteria.where("allPathId").is(apiDetailParam.getId())).with(Sort.by("_id").descending()).limit(1);
			lastApiCallQuery.fields().include("res_rows", "latency");
			ApiCallEntity lastApiCall = apiCallService.findOne(lastApiCallQuery);
			if (null != lastApiCall && null != lastApiCall.getResRows() && lastApiCall.getResRows() > 0) {
				//最新一次的响应时间
				apiDetailVo.setResponseTime(BigDecimal.valueOf(lastApiCall.getLatency().doubleValue())
						.divide(BigDecimal.valueOf(lastApiCall.getResRows()), 2, RoundingMode.HALF_UP).doubleValue());
				//最新一次的的耗时
				apiDetailVo.setTimeConsuming(lastApiCall.getLatency().longValue());
			}
			// 总行数
			apiDetailVo.setVisitTotalLine(apiCallStatsDto.getResponseDataRowTotalCount());
			//查询客户端
			Set<String> clientIds = apiCallStatsDto.getClientIds();
			Query applicationQuery = Query.query(Criteria.where("id").in(clientIds));
			applicationQuery.fields().include("id", "name");
			List<ApplicationDto> applicationDtoList = applicationService.findAll(applicationQuery);
			applicationDtoList.forEach(applicationDto -> {
				Map<String, String> clientNameMap = new HashMap<>();
				clientNameMap.put("id", applicationDto.getId().toString());
				clientNameMap.put("name", applicationDto.getName());
				apiDetailVo.getClientNameList().add(clientNameMap);
			});
		}

		Integer guanluary = apiDetailParam.getGuanluary();

		ZonedDateTime end = ZonedDateTime.now().withSecond(0).withNano(0);
		ZonedDateTime start = end.minusMinutes(guanluary).withSecond(0).withNano(0);
		Date startDate = Date.from(start.toInstant());
		Date endDate = Date.from(end.toInstant());
		Query query = Query.query(Criteria.where("moduleId").is(apiDetailParam.getId())
						.andOperator(
								Criteria.where("apiCallTime").gte(startDate),
								Criteria.where("apiCallTime").lte(endDate)
						))
				.with(Sort.by("apiCallTime").ascending());
		List<ApiCallMinuteStatsDto> apiCallMinuteStatsDtoList = apiCallMinuteStatsService.findAll(query);
		IntStream.range(0, guanluary).forEach(i -> {
			long pointTime = startDate.getTime() + i * oneMinuteMillSeconds;
			apiDetailVo.getTime().add(pointTime);
			ApiCallMinuteStatsDto pointStatsDto = apiCallMinuteStatsDtoList.stream().filter(apiCallMinuteStatsDto -> apiCallMinuteStatsDto.getApiCallTime().getTime() == pointTime).findFirst().orElse(null);
			if (null != pointStatsDto) {
				apiDetailVo.getValue().add(pickValue(apiDetailParam, pointStatsDto));
			} else {
				apiDetailVo.getValue().add(0);
			}
		});
		return apiDetailVo;
	}

	public Object pickValue(ApiDetailParam apiDetailParam, ApiCallMinuteStatsDto apiCallMinuteStatsDto) {
		Object value = 0;
		if ("latency".equals(apiDetailParam.getType())) {
			value = apiCallMinuteStatsDto.getTotalResponseTime();
		} else if ("visitTotalLine".equals(apiDetailParam.getType())) {
			value = apiCallMinuteStatsDto.getResponseDataRowTotalCount();
		} else if ("responseTime".equals(apiDetailParam.getType())) {
			value = apiCallMinuteStatsDto.getResponseTimePerRow();
		} else if ("speed".equals(apiDetailParam.getType())) {
			value = apiCallMinuteStatsDto.getTransferBytePerSecond();
		}
		return value;
	}

	public List<ModulesDto> findByConnectionId(String connectionId) {
		List<ModulesDto> modulesDtoList = findAll(Query.query(Criteria.where("connection").is(MongoUtils.toObjectId(connectionId)).and("is_deleted").ne(true)));
		modulesDtoList.forEach(ModulesDto::withPathSettingIfNeed);
		return modulesDtoList;
	}


	/**
	 * 生成,compare update function，just add check function
	 *
	 * @param modulesDto
	 * @param userDetail
	 * @return
	 */
	public ModulesDto generate(ModulesDto modulesDto, UserDetail userDetail) {
		if (nameExists(modulesDto.getId(), modulesDto.getName())) {
			throw new BizException("Modules.Name.Existed");
		}
		if (isBasePathAndVersionRepeat(modulesDto.getId(), modulesDto.getBasePath(), modulesDto.getApiVersion(), modulesDto.getPrefix())) {
			throw new BizException(MODULES_BASE_PATH_AND_VERSION_EXISTED, paths(modulesDto.getBasePath(), modulesDto.getApiVersion(), modulesDto.getPrefix()));
		}
		checkoutInputParamIsValid(modulesDto);
		modulesDto.setStatus(ModuleStatusEnum.PENDING.getValue());
		Where where = new Where();
		where.put("id", modulesDto.getId().toString());
		return super.upsertByWhere(where, modulesDto, userDetail);
	}

	void checkoutFieldAliasNameIsValid(Path path) {
		if (CollectionUtils.isEmpty(path.getFields())) {
			//至少选中一个字段
			throw new BizException("module.save.check.not-empty");
		}
		List<Field> fields = path.getFields();
		String spiltChars = "@to@";
		Map<String, List<Field>> collect = fields.stream()
				.filter(Objects::nonNull)
				.filter(f -> StringUtils.isNotBlank(f.getFieldName()))
				.filter(f -> StringUtils.isNotBlank(f.getFieldAlias()))
				.collect(Collectors.groupingBy(f -> {
					String[] split = f.getFieldName().split("\\.");
					if (split.length == 1) {
						return "";
					}
					return split[split.length - 2] + spiltChars;
				}));
		Map<String, AtomicInteger> fieldAliasRepeatMap = new HashMap<>();
		collect.forEach((suffix, aliasList) ->
			aliasList.forEach(e -> fieldAliasRepeatMap
							.computeIfAbsent(suffix + e.getFieldAlias(), key -> new AtomicInteger(0))
							.addAndGet(1)
					)
		);
		StringJoiner joiner = new StringJoiner(", ");
		fieldAliasRepeatMap.forEach((k, v) -> {
			if (v.get() > 1) {
				String[] split = k.split(spiltChars);
				joiner.add(split[split.length - 1]);
			}
		});
		if (joiner.length() > 0) {
			throw new BizException("module.save.check.repat", joiner.toString());
		}
	}



	private void checkoutInputParamIsValid(ModulesDto modulesDto) {
		String apiType = modulesDto.getApiType();
		List<Path> paths = modulesDto.getPaths();
		if (StringUtils.isBlank(modulesDto.getDataSource())) throw new BizException("datasource can't be null");
		if (StringUtils.isBlank(modulesDto.getTableName())) throw new BizException("tableName can't be null");
		if (StringUtils.isBlank(modulesDto.getApiType())) throw new BizException("apiType can't be null");
		if (StringUtils.isBlank(modulesDto.getConnectionId())) throw new BizException("connectionId can't be null");
		if (StringUtils.isBlank(modulesDto.getConnectionType())) throw new BizException("connectionType can't be null");
		if (StringUtils.isBlank(modulesDto.getConnectionName())) throw new BizException("connectionName can't be null");
		if (CollectionUtils.isNotEmpty(paths)) {
			for (Path path : paths) {
				//base param can't be null
				List<Param> params = path.getParams();
				if (CollectionUtils.isEmpty(params))
					throw new BizException("params can't be null");
				Map<String, List<Param>> paramMap = params.stream().collect(Collectors.groupingBy(Param::getName));
				List<Param> pages = paramMap.get("page");
				List<Param> limits = paramMap.get("limit");
				List<Param> filters = paramMap.get("filter");
				if (ApiTypeEnum.DEFAULT_API.getValue().equals(apiType) || ApiTypeEnum.CUSTOMER_QUERY.getValue().equals(apiType)) {
					if (CollectionUtils.isEmpty(pages))
						throw new BizException("paths's page can't be null");
					if (CollectionUtils.isEmpty(limits))
						throw new BizException("paths's limit can't be null");
					if (ApiTypeEnum.DEFAULT_API.getValue().equals(apiType) && CollectionUtils.isEmpty(filters))
						throw new BizException("paths's filter can't be null");
				}
				//input params type checkout
				for (Param param : params) {
					if (ApiTypeEnum.DEFAULT_API.getValue().equals(apiType) && StringUtils.isNotBlank(param.getType()) && "object".equalsIgnoreCase(param.getType().trim()))
						continue;
					if (!ParamTypeEnum.isValid(param.getType(), param.getDefaultvalue()))
						throw new BizException(param.getName() + " is invalid");
				}
				checkoutFieldAliasNameIsValid(path);
			}
		}
	}

	public void batchLoadTask(HttpServletResponse response, List<String> ids, UserDetail user) {

		List<TaskUpAndLoadDto> jsonList = new ArrayList<>();
		List<ModulesDto> allModules = findAllModulesByIds(ids);
		Map<String, ModulesDto> modulesDtoMap = allModules.stream().collect(Collectors.toMap(t -> t.getId().toHexString(), Function.identity(), (e1, e2) -> e1));
		for (String id : ids) {
			ModulesDto modulesDto = modulesDtoMap.get(id);
			if (null != modulesDto) {
				modulesDto.setCreateUser(null);
				modulesDto.setCustomId(null);
				modulesDto.setLastUpdBy(null);
				modulesDto.setUserId(null);
				modulesDto.setListtags(null);
				jsonList.add(new TaskUpAndLoadDto("Modules", JsonUtil.toJsonUseJackson(modulesDto)));

				DataSourceConnectionDto dataSourceConnectionDto = dataSourceService.findById(MongoUtils.toObjectId(modulesDto.getConnectionId()));
				Map<String, Object> dataSourceConnectionDtoConfig = dataSourceConnectionDto.getConfig();
				if (null != dataSourceConnectionDtoConfig) {
					dataSourceConnectionDtoConfig.forEach((k, v) -> {
						if (MASK_PROPERTIES.contains(k)) {
							dataSourceConnectionDtoConfig.put(k, "");
						}
					});
				}
				dataSourceConnectionDto.setConnectionString(null);
				dataSourceConnectionDto.setCreateUser(null);
				dataSourceConnectionDto.setCustomId(null);
				dataSourceConnectionDto.setLastUpdBy(null);
				dataSourceConnectionDto.setUserId(null);
				dataSourceConnectionDto.setListtags(null);
				String databaseQualifiedName = MetaDataBuilderUtils.generateQualifiedName("database", dataSourceConnectionDto, null);
				MetadataInstancesDto dataSourceMetadataInstance = metadataInstancesService.findOne(
						Query.query(Criteria.where("qualified_name").is(databaseQualifiedName).and("is_deleted").ne(true)), user);
				jsonList.add(new TaskUpAndLoadDto("MetadataInstances", JsonUtil.toJsonUseJackson(dataSourceMetadataInstance)));
				jsonList.add(new TaskUpAndLoadDto("Connections", JsonUtil.toJsonUseJackson(dataSourceConnectionDto)));
			}
		}
		String json = JsonUtil.toJsonUseJackson(jsonList);

		AtomicReference<String> fileName = new AtomicReference<>("");
		String yyyymmdd = DateUtil.today().replaceAll("-", "");
		FunctionUtils.isTureOrFalse(ids.size() > 1).trueOrFalseHandle(
				() -> fileName.set("module_batch" + "-" + yyyymmdd),
				() -> fileName.set(modulesDtoMap.get(ids.get(0)).getName() + "-" + yyyymmdd)
		);
		fileService.viewImg1(json, response, fileName.get() + ".json.gz");
	}

	/**
	 * 优化的批量导入方法，支持基于名称的冲突检测和三种导入模式
	 *
	 * @param multipartFile 导入文件
	 * @param user 用户信息
	 * @param importMode 导入模式
	 */
	public void batchUpTask(MultipartFile multipartFile, UserDetail user, ImportModeEnum importMode) {
		if (importMode == null) {
			importMode = ImportModeEnum.REPLACE; // 默认为替换模式
		}

		if (!Objects.requireNonNull(multipartFile.getOriginalFilename()).endsWith("json.gz")) {
			//不支持其他的格式文件
			throw new BizException("Modules.ImportFormatError");
		}
		try {
			byte[] bytes = GZIPUtil.unGzip(multipartFile.getBytes());

			String json = new String(bytes, StandardCharsets.UTF_8);

			List<ModulesUpAndLoadDto> modulesUpAndLoadDtos = JsonUtil.parseJsonUseJackson(json, new TypeReference<List<ModulesUpAndLoadDto>>() {
			});

			if (modulesUpAndLoadDtos == null) {
				//不支持其他的格式文件
				throw new BizException("Modules.ImportFormatError");
			}

			List<MetadataInstancesDto> metadataInstancess = new ArrayList<>();
			List<ModulesDto> modulesDtos = new ArrayList<>();
			List<DataSourceConnectionDto> connections = new ArrayList<>();
			for (ModulesUpAndLoadDto modulesUpAndLoadDto : modulesUpAndLoadDtos) {
				try {
					String dtoJson = modulesUpAndLoadDto.getJson();
					if (org.apache.commons.lang3.StringUtils.isBlank(modulesUpAndLoadDto.getJson())) {
						continue;
					}
					if ("MetadataInstances".equals(modulesUpAndLoadDto.getCollectionName())) {
						metadataInstancess.add(JsonUtil.parseJsonUseJackson(dtoJson, MetadataInstancesDto.class));
					} else if ("Modules".equals(modulesUpAndLoadDto.getCollectionName())) {
						ModulesDto modulesDto = JsonUtil.parseJsonUseJackson(dtoJson, ModulesDto.class);
						checkoutInputParamIsValid(modulesDto);
						modulesDto.setConnection(MongoUtils.toObjectId(modulesDto.getConnectionId()));
						modulesDtos.add(modulesDto);
					} else if ("Connections".equals(modulesUpAndLoadDto.getCollectionName())) {
						connections.add(JsonUtil.parseJsonUseJackson(dtoJson, DataSourceConnectionDto.class));
					}
				} catch (Exception e) {
					log.error("error", e);
				}
			}

			Map<String, DataSourceConnectionDto> conMap = new HashMap<>();
			Map<String, MetadataInstancesDto> metaMap = new HashMap<>();
			try {
				conMap = dataSourceService.batchImport(connections, user, importMode);
				metaMap = metadataInstancesService.batchImport(metadataInstancess, user, conMap,null,null);
			} catch (Exception e) {
				log.error("metadataInstancesService.batchImport error", e);
			}
			try {
				batchImport(modulesDtos, user, importMode, conMap, metaMap);
				// TAP-12057 · P3-1：声明已落库、conMap 已建立，此刻才谈得上把索引建到目标库（ADR-0002）
				servingIndexLandingService.landAfterImport(modulesDtos, conMap, user);
			} catch (Exception e) {
				log.error("Modules.batchImport error", e);
			}

		} catch (Exception e) {
			//e.printStackTrace();
			//不支持其他的格式文件
			throw new BizException("Modules.ImportFormatError");
		}

	}

	/**
	 * 优化的批量导入方法，支持基于名称的匹配和三种导入模式
	 *
	 * @param modulesDtos 模块列表
	 * @param user 用户信息
	 * @param importMode 导入模式
	 * @param conMap 连接映射
	 * @param metaMap 元数据映射
	 */
	public Map<String, Object> batchImport(List<ModulesDto> modulesDtos, UserDetail user, ImportModeEnum importMode,
							Map<String, DataSourceConnectionDto> conMap, Map<String, MetadataInstancesDto> metaMap) {

		Map<String, Object> importResult = new HashMap<>();
		for (ModulesDto modulesDto : modulesDtos) {
			try {
				modulesDto.setIsDeleted(false);
				modulesDto.setStatus(ModuleStatusEnum.PENDING.getValue());
				alignConnectionWithDataSource(modulesDto);
				removeStatusInfo(modulesDto);
				// 根据导入模式处理
				switch (importMode) {
					case REPLACE,REUSE_EXISTING: {
						// 基于名称查找现有模块
						ModulesDto existingModuleByName = findExistingModuleByName(modulesDto.getName(), user);
						handleReplaceMode(modulesDto, existingModuleByName, user, conMap, importResult);
						break;
					}
					case GROUP_IMPORT:
						// 按 _id 查重：找到则覆盖，未找到则以原 _id 插入
						handleGroupImportModuleMode(modulesDto, user, importResult);
						break;
					case IMPORT_AS_COPY:
						handleImportAsCopyMode(modulesDto, user, conMap);
						break;
					case CANCEL_IMPORT: {
						ModulesDto existingModuleByName = findExistingModuleByName(modulesDto.getName(), user);
						if (null != existingModuleByName) {
							return importResult;
						} else {
							if (checkConnectionIdDuplicate(modulesDto, conMap)) {
								return importResult;
							} else {
								handleImportAsCopyMode(modulesDto, user, conMap);
							}
						}
						break;
					}
					default:
						// 默认使用复制导入
						handleImportAsCopyMode(modulesDto, user, conMap);
						break;
				}
			}catch (Exception e){
				if (null != modulesDto.getId()) {
					importResult.put(modulesDto.getId().toHexString(), ExceptionUtils.getStackTrace(e));
				}
				// TAP-11891: 模块(API)导入同样 fail-fast，错误立即抛出，避免静默吞错导致部分导入却整体报成功
				throw e;
			}
		}
		return importResult;
	}

	/**
	 * TAP-12425：以 datasource（回退 connectionId）为准重建 connection。
	 *
	 * <p>导入包里的 connection 不可信：老包把 ObjectId 序列化成了 {@code {"timestamp":..,"date":..}}，
	 * 回读时会得到一个随机 ObjectId 或 null。datasource / connectionId 是字符串，能原样往返，
	 * 且 API Server 本身就是按 datasource 去匹配数据源的，因此它们才是权威来源。</p>
	 *
	 * <p>两者都不可用时保持原值不动，交由后续 {@link #updateConnectionIds} 的 conMap 映射处理。</p>
	 */
	protected void alignConnectionWithDataSource(ModulesDto modulesDto) {
		String connectionId = StringUtils.isNotBlank(modulesDto.getDataSource())
				? modulesDto.getDataSource() : modulesDto.getConnectionId();
		ObjectId connection = MongoUtils.toObjectId(connectionId);
		if (connection == null) {
			return;
		}
		modulesDto.setConnection(connection);
		modulesDto.setConnectionId(connectionId);
		modulesDto.setDataSource(connectionId);
	}

	/**
	 * 根据名称查找现有模块
	 */
	protected ModulesDto findExistingModuleByName(String name, UserDetail user) {
		Query query = new Query(Criteria.where("name").is(name).and("is_deleted").ne(true));
		query.fields().include("_id", "user_id", "name","status");
		return findOne(query, user);
	}

	/**
	 * GROUP_IMPORT 模式的模块导入处理：按 _id 查重，找到则覆盖更新，未找到则以原 _id 插入。
	 * Connection._id 已在导入时保留，无需更新 connectionId 映射。
	 */
	protected void handleGroupImportModuleMode(ModulesDto modulesDto, UserDetail user, Map<String, Object> importResult) {
		if (modulesDto.getId() == null) {
			ModulesEntity importEntity = repository.importEntity(convertToEntity(ModulesEntity.class, modulesDto), user);
			log.info("import api modules (group, no id) {}", importEntity);
			return;
		}
		Query idQuery = new Query(Criteria.where("_id").is(modulesDto.getId()).and("is_deleted").ne(true));
		idQuery.fields().include("_id", "user_id", "name", "status");
		ModulesDto existingById = findOne(idQuery);

		if (existingById != null) {
			// 已存在相同 _id，覆盖更新
			String existStatus = existingById.getStatus();
			if (ModuleStatusEnum.ACTIVE.getValue().equals(existStatus)) {
				existingById.setStatus(ModuleStatusEnum.PENDING.getValue());
				updateModuleById(existingById, user);
				modulesDto.setStatus(ModuleStatusEnum.ACTIVE.getValue());
			}
			Long count = updateByWhere(new Query(Criteria.where("_id").is(modulesDto.getId())), modulesDto, user);
			importResult.put(modulesDto.getId().toHexString(), count);
		} else {
			// 不存在，以原 _id 插入
			ModulesEntity importEntity = repository.importEntity(convertToEntity(ModulesEntity.class, modulesDto), user);
			log.info("import api modules (group) {}", importEntity);
		}
	}

	/**
	 * 处理替换模式
	 */
	protected void handleReplaceMode(ModulesDto modulesDto, ModulesDto existingModule, UserDetail user,
								  Map<String, DataSourceConnectionDto> conMap,Map<String, Object> importResult) {
		if (existingModule != null) {
			// 保留现有模块的ID，使用导入数据覆盖
			ObjectId existingId = existingModule.getId();
			modulesDto.setId(existingId);
			String existStatus = existingModule.getStatus();
			if(existStatus.equals(ModuleStatusEnum.ACTIVE.getValue())) {
				existingModule.setStatus(ModuleStatusEnum.PENDING.getValue());
				updateModuleById(existingModule, user);
				modulesDto.setStatus(ModuleStatusEnum.ACTIVE.getValue());
			}
			// 更新连接ID映射
			updateConnectionIds(modulesDto, conMap);
			// 更新现有模块
			Long count = updateByWhere(new Query(Criteria.where("_id").is(existingId)), modulesDto, user);
			importResult.put(existingId.toHexString(),count);
		} else {
			Query idQuery = new Query(Criteria.where("_id").is(modulesDto.getId()).and("is_deleted").ne(true));
			idQuery.fields().include("_id", "user_id", "name");
			ModulesDto existingModuleByID = findOne(idQuery);
			if (null != existingModuleByID) {
				modulesDto.setId(new ObjectId());
			}
			// 更新连接ID映射
			updateConnectionIds(modulesDto, conMap);

			ModulesEntity importEntity = repository.importEntity(convertToEntity(ModulesEntity.class, modulesDto), user);
			log.info("import api modules {}", importEntity);
		}
	}

	/**
	 * 处理复制模式
	 */
	protected void handleImportAsCopyMode(ModulesDto modulesDto, UserDetail user,
									   Map<String, DataSourceConnectionDto> conMap) {
		Query idQuery = new Query(Criteria.where("_id").is(modulesDto.getId()).and("is_deleted").ne(true));
		idQuery.fields().include("_id", "user_id", "name");
		ModulesDto existingModuleByID = findOne(idQuery);

		// 不再基于名称重命名，使用 _id 保证唯一性

		if (existingModuleByID != null) {
			modulesDto.setId(new ObjectId());
		}

		// 更新连接ID映射
		updateConnectionIds(modulesDto, conMap);

		ModulesEntity importEntity = repository.importEntity(convertToEntity(ModulesEntity.class, modulesDto), user);
		log.info("import api modules {}", importEntity);
	}

	/**
	 * 检查连接ID是否重复
	 */
	protected boolean checkConnectionIdDuplicate(ModulesDto modulesDto, Map<String, DataSourceConnectionDto> conMap) {
		if (modulesDto.getConnectionId() != null && conMap.containsKey(modulesDto.getConnectionId())) {
			return conMap.get(modulesDto.getConnectionId()) == null;
		}
		return false;
	}

	/**
	 * 更新模块中的连接ID映射
	 */
	protected void updateConnectionIds(ModulesDto modulesDto, Map<String, DataSourceConnectionDto> conMap) {
		if (modulesDto.getConnectionId() != null && conMap.containsKey(modulesDto.getConnectionId())) {
			DataSourceConnectionDto dataSourceCon = conMap.get(modulesDto.getConnectionId());
			if (dataSourceCon != null) {
				modulesDto.setConnectionId(dataSourceCon.getId().toString());
				modulesDto.setConnection(dataSourceCon.getId());
				modulesDto.setDataSource(dataSourceCon.getId().toString());
				modulesDto.setConnectionName(dataSourceCon.getName());
				modulesDto.setConnectionType(dataSourceCon.getDatabase_type());
			}
		}
	}

	protected boolean checkTaskNameNotError(String newName, UserDetail user, ObjectId id) {
		Criteria criteria = Criteria.where("name").is(newName).and("is_deleted").ne(true);
		if (id != null) {
			criteria.and("_id").ne(id);
		}
		Query query = new Query(criteria);
		long count = count(query, user);
		return count > 0;
	}

	public List<ModulesDto> findAllModulesByIds(List<String> list) {
		List<ObjectId> ids = list.stream()
				.map(MongoUtils::toObjectId)
				.filter(Objects::nonNull)
				.collect(Collectors.toList());
		if (ids.isEmpty()) {
			return new ArrayList<>();
		}
		Query query = new Query(Criteria.where("_id").in(ids));
		List<ModulesEntity> entityList = findAllEntity(query);
		return CglibUtil.copyList(entityList, ModulesDto::new);
	}

	public void updateOutParameter(String id, DiscoveryFieldDto discoveryFieldDto, UserDetail userDetail) {
		if (org.springframework.util.StringUtils.isEmpty(id)) {
			throw new BizException("IllegalArgument", "Id");
		}
		Criteria criteria = Criteria.where("_id").is(MongoUtils.toObjectId(id));
		Query query = new Query(criteria);
		Update update = new Update().set("paths.$[].fields.$[id1].description", discoveryFieldDto.getBusinessDesc())
				.filterArray("id1.id", discoveryFieldDto.getId());
		update(query, update, userDetail);
	}

	/**
	 * 只更新一个 Module 的 {@code servingIndexes}（TAP-12057 · 索引 tab 与编辑态解绑）。
	 *
	 * <p><b>为什么要一条窄写路径</b>：索引 tab 的「勾选即存」不能借道 {@link #updateModuleById}——那条路会把
	 * 前端整张表单回写，而前端进编辑态时会把 {@code status} 翻成 {@code pending}，于是「收录一条索引」的副作用
	 * 是把已发布的 API 撤下发布；它还会跑 {@code checkModule}（basePath/名称查重），让一次与 API 定义无关的勾选
	 * 可能被别的 API 的路径冲突挡下。本方法只 {@code $set} 这一个字段，其余一概不碰。</p>
	 *
	 * <p>写入前照样过 {@link ServingIndexNormalizer}（ADR-0001 / P2-1）：确定性排序 + 方向显式，
	 * 与编辑保存路径同口径，否则同一份索引经两条路径写出两种 JSON、CICD 全量 diff 误报变更。</p>
	 *
	 * <p>空列表是合法输入（取消最后一条勾选），照写不误——不能当成「没传」跳过。</p>
	 */
	public void updateServingIndexes(String id, List<ServingIndex> servingIndexes, UserDetail userDetail) {
		if (StringUtils.isBlank(id)) {
			throw new BizException("IllegalArgument", "Id");
		}
		List<ServingIndex> normalized = ServingIndexNormalizer.normalize(servingIndexes);
		updateById(MongoUtils.toObjectId(id), new Update().set("servingIndexes",
				normalized == null ? new ArrayList<ServingIndex>() : normalized), userDetail);
	}

	public void updateIntParameter(String id, Param param, UserDetail userDetail) {
		if (org.springframework.util.StringUtils.isEmpty(id)) {
			throw new BizException("IllegalArgument", "Id");
		}
		Criteria criteria = Criteria.where("_id").is(MongoUtils.toObjectId(id));
		Query query = new Query(criteria);
		Update update = new Update().set("paths.$[].params.$[id1].description", param.getDescription())
				.filterArray("id1.name", param.getName());
		update(query, update, userDetail);
	}

	public void saveWord(HttpServletResponse response, List<String> ids, String ip, UserDetail user) {
		if (CollectionUtils.isEmpty(ids) || StringUtils.isBlank(ip)) {
			return;
		}
		List<ModulesDto> allModules = findAllModulesByIds(ids);
		Map<String, List<ModulesDto>> modules = allModules.stream().collect(Collectors.groupingBy(modulesDto -> {
			return modulesDto.getListtags().get(0).getValue();
		}));
		ApiView apiView = ApiViewUtil.convert(modules, ip);
		apiView.getApiTypeList();
		InputStream is = this.getClass().getClassLoader().getResourceAsStream("template/testTemplate.docx");
		if (is == null) {
			log.error("未找到模板文件");
		}
		LoopRowTableRenderPolicy hackLoopTableRenderPolicy = new LoopRowTableRenderPolicy();
		Configure config = Configure.builder()
				.bind("params", hackLoopTableRenderPolicy)
				.bind("fields", hackLoopTableRenderPolicy)
				.bind("TOC", new TOCRenderPolicy())
				.bind("code", new HighlightRenderPolicy())
				.useSpringEL()
				.build();
		XWPFTemplate template = null;
		try {
			template = XWPFTemplate.compile(is, config)
					.render(apiView);
		} catch (Exception e) {
			log.error("render template error{}", e);
		}
		AtomicReference<String> fileName = new AtomicReference<>("");
		String yyyymmdd = DateUtil.today().replaceAll("-", "");
		FunctionUtils.isTureOrFalse(ids.size() > 1).trueOrFalseHandle(
				() -> fileName.set("api_word" + "-" + yyyymmdd),
				() -> fileName.set(allModules.get(0).getName() + "-" + yyyymmdd)
		);
		fileService.viewWord(template, response, fileName.get());
	}

	public void updatePermissions(ModulesPermissionsDto permissions, UserDetail userDetail) {
		// 判断是批量更新还是单个更新
		if (StringUtils.isNotBlank(permissions.getAclName())) {
			// 批量更新：只有指定的 moduleIds 才能拥有该 aclName
			batchUpdatePermissionsExclusive(permissions.getModuleIds(), permissions.getAclName(), userDetail);
		} else if (StringUtils.isNotBlank(permissions.getModuleId()) && CollectionUtils.isNotEmpty(permissions.getAcl())) {
			// 单个更新：原有逻辑
			Update update = new Update();
			update.set("paths.$[].acl", permissions.getAcl());
			updateById(permissions.getModuleId(), update, userDetail);
		} else {
			throw new BizException("Modules.Permission.Scope.Null");
		}
	}

	/**
	 * 批量更新权限
	 * 只有指定的 moduleIds 才能拥有该 aclName，其他所有模块将被移除该权限
	 *
	 * @param moduleIds 要拥有权限的模块ID列表
	 * @param aclName 权限名称
	 * @param userDetail 用户信息
	 */
	private void batchUpdatePermissionsExclusive(List<String> moduleIds, String aclName, UserDetail userDetail) {
		if (CollectionUtils.isEmpty(moduleIds)) {
			// 如果目标列表为空，移除所有模块的该权限
			Query removeAllQuery = new Query(Criteria.where("is_deleted").ne(true)
				.and("paths.acl").is(aclName));
			Update removeUpdate = new Update();
			removeUpdate.pull("paths.$[].acl", aclName);
			repository.update(removeAllQuery, removeUpdate, userDetail);
			return;
		}

		List<ObjectId> targetObjectIds = moduleIds.stream()
			.map(MongoUtils::toObjectId)
			.collect(Collectors.toList());

		// 从当前拥有该权限但不在目标列表中的模块移除权限
		Query removeQuery = new Query(Criteria.where("is_deleted").ne(true)
			.and("paths.acl").is(aclName)
			.and("_id").nin(targetObjectIds));
		Update removeUpdate = new Update();
		removeUpdate.pull("paths.$[].acl", aclName);
		repository.update(removeQuery, removeUpdate, userDetail);

		// 给目标模块中还没有该权限的模块添加权限
		Query addQuery = new Query(Criteria.where("_id").in(targetObjectIds)
			.and("is_deleted").ne(true)
			.and("paths.acl").ne(aclName));
		Update addUpdate = new Update();
		addUpdate.addToSet("paths.$[].acl", aclName);
		repository.update(addQuery, addUpdate, userDetail);
	}

	public void updateTags(ModulesTagsDto modulesTagsDto, UserDetail userDetail) {
		if (CollectionUtils.isEmpty(modulesTagsDto.getListtags())) throw new BizException("Modules.Tags.Null");
		Update update = new Update();
		update.set("listtags", modulesTagsDto.getListtags());
		updateById(modulesTagsDto.getModuleId(), update, userDetail);
	}

	public static class TAG {
		private TAG() {}
		public static final String DESCRIPTION = "description";
	}
}
