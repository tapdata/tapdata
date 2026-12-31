package com.tapdata.tm.ds.controller;

import com.tapdata.tm.audit.Audited;

import com.tapdata.tm.audit.AuditAction;

import cn.hutool.core.lang.Assert;
import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fasterxml.jackson.core.type.TypeReference;
import com.tapdata.manager.common.utils.StringUtils;
import com.tapdata.tm.base.controller.BaseController;
import com.tapdata.tm.base.dto.Field;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.task.dto.ImportModeEnum;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.CreateTypeEnum;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.bean.NoSchemaFilter;
import com.tapdata.tm.ds.dto.BatchUpdateAgentSettingsRequest;
import com.tapdata.tm.ds.dto.ConnectionAgentCheckRequest;
import com.tapdata.tm.ds.dto.ConnectionAgentConflictReport;
import com.tapdata.tm.ds.dto.BatchUpdateAgentSettingsResponse;
import com.tapdata.tm.ds.dto.ConnectionStats;
import com.tapdata.tm.ds.dto.ConnectionWithName;
import com.tapdata.tm.ds.dto.UpdateTagsDto;
import com.tapdata.tm.ds.entity.DataSourceEntity;
import com.tapdata.tm.ds.param.ValidateTableParam;
import com.tapdata.tm.ds.service.impl.DataSourceService;
import com.tapdata.tm.ds.vo.AllDataSourceConnectionVo;
import com.tapdata.tm.ds.vo.ValidateTableVo;
import com.tapdata.tm.task.param.BatchApplyListTagsParam;
import com.tapdata.tm.metadatadefinition.service.MetadataDefinitionService;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionDataTypeEnums;
import com.tapdata.tm.permissions.constants.DataPermissionMenuEnums;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.user.service.UserService;
import com.tapdata.tm.utils.BeanUtil;
import com.tapdata.tm.utils.Lists;
import com.tapdata.tm.utils.MongoUtils;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.enums.ParameterIn;
import io.swagger.v3.oas.annotations.tags.Tag;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.entity.utils.JsonParser;
import io.tapdata.entity.utils.TypeHolder;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import jakarta.servlet.http.HttpServletResponse;
import lombok.Setter;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;

import jakarta.servlet.http.HttpServletRequest;
import org.springframework.web.multipart.MultipartFile;

import java.io.IOException;
import java.util.*;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static com.tapdata.tm.ds.utils.DataSourceServiceUtil.SSL_KEY_MASK;
import static com.tapdata.tm.ds.utils.DataSourceServiceUtil.redactSslConfig;
import static com.tapdata.tm.ds.utils.DataSourceServiceUtil.isAccessCodeSession;
import static com.tapdata.tm.utils.MongoUtils.toObjectId;

/**
 * @Author: Zed
 * @Date: 2021/8/19
 * @Description: 数据源连接相关接口
 */
@RestController
@CrossOrigin("*")
@Tag(name = "Connections", description = "数据源连接相关接口")
@RequestMapping({"api/Connections", "/api/v2/ds"})
@Setter(onMethod_ = {@Autowired})
public class DataSourceController extends BaseController {

    private DataSourceService dataSourceService;
    private TaskService taskService;
    private UserService userService;

    private MetadataDefinitionService metadataDefinitionService;

    /**
     * 添加数据源连接
     *
     * @param connection 数据源连接实体
     * @return DataSourceConnectionDto
     */
    @Operation(summary = "添加数据源连接")
    @PostMapping
    @Audited(value = AuditAction.DATASOURCE_CREATE, objectId = "#result?.id", objectName = "#connection.name")
    public ResponseMessage<DataSourceConnectionDto> add(@RequestBody DataSourceConnectionDto connection, @RequestParam(name = "id", required = false) String id) {
        UserDetail user = getLoginUser();
        if (StringUtils.isNotBlank(id)) {
            connection.setId(new ObjectId(id));
            return success(maskSslSecrets(dataSourceService.addWithSpecifiedId(connection, user), user));
        }
        connection.setId(null);
        return success(maskSslSecrets(dataSourceService.add(connection, user), user));
    }

    /**
     * 修改数据源
     *
     * @param updateDto 修改后的名称
     * @return DataSourceConnectionDto
     */
    @Operation(summary = "修改数据源连接")
    @PatchMapping
    @Audited(value = AuditAction.DATASOURCE_UPDATE, objectId = "#updateDto.id", objectName = "#updateDto.name")
    public ResponseMessage<DataSourceConnectionDto> update(@RequestBody DataSourceConnectionDto updateDto) {
			UserDetail userDetail = getLoginUser();
			DataSourceConnectionDto resultDto = DataPermissionMenuEnums.Connections.checkAndSetFilter(userDetail, DataPermissionActionEnums.Edit, () -> {
				return dataSourceService.update(userDetail, updateDto, !(
					DataSourceEntity.STATUS_TESTING.equals(updateDto.getStatus()) || "loading".equals(updateDto.getLoadFieldsStatus()) // 界面连接测试和加载模型不修改时间
				));
			});
        return success(maskSslSecrets(resultDto, userDetail));
    }

    /**
     * 测试连接时，以及修改属性，都调用该方法
     *
     * @param dataSource dataSource
     * @return DataSourceConnectionDto
     */
    @Operation(summary = "Patch attributes for a model instance and persist it into the data source")
    @PatchMapping("{id}")
    @Audited(value = AuditAction.DATASOURCE_UPDATE, objectId = "#id")
    public ResponseMessage<DataSourceConnectionDto> updateById(@PathVariable("id") String id, @RequestBody(required = false) DataSourceConnectionDto dataSource) {
			UserDetail userDetail = getLoginUser();
			DataPermissionActionEnums actionEnums = Optional.ofNullable(dataSource).map(ds -> {
				return DataSourceConnectionDto.STATUS_TESTING.equals(dataSource.getStatus()) || "loading".equals(dataSource.getLoadFieldsStatus());
			}).orElse(false) ? DataPermissionActionEnums.View : DataPermissionActionEnums.Edit;
			DataSourceConnectionDto resultDto = DataPermissionMenuEnums.Connections.checkAndSetFilter(userDetail, actionEnums, () -> {
                DataSourceConnectionDto candidate = Optional.ofNullable(dataSource).orElseGet(DataSourceConnectionDto::new);
                candidate.setId(MongoUtils.toObjectId(id));
                DataSourceConnectionDto updated = dataSourceService.update(userDetail, candidate, !(
                        DataSourceEntity.STATUS_TESTING.equals(candidate.getStatus()) || "loading".equals(candidate.getLoadFieldsStatus())));
                if (Boolean.FALSE.equals(candidate.getHeartbeatEnable())) {
                    taskService.deleteHeartbeatByConnId(userDetail, id);
                }
                return updated;
			});
			return success(maskSslSecrets(resultDto, userDetail));
		}

    @PostMapping("agent-settings-conflicts")
    public ResponseMessage<ConnectionAgentConflictReport> checkAgentSettings(@RequestBody ConnectionAgentCheckRequest request) {
        UserDetail user = getLoginUser();
        return success(DataPermissionMenuEnums.Connections.checkAndSetFilter(user, DataPermissionActionEnums.Edit,
                () -> dataSourceService.checkConnectionAgentSettings(request, user)));
    }

    @PostMapping("agent-settings-conflicts/tasks")
    @Audited(value = AuditAction.TASK_UPDATE, objectId = "#request.taskEdits?.![id]", summary = "'update task agent settings'")
    public ResponseMessage<com.tapdata.tm.ds.dto.ConnectionTaskAgentResult> updateConflictTaskAgents(
            @RequestBody com.tapdata.tm.ds.dto.ConnectionTaskAgentRequest request) {
        UserDetail user = getLoginUser();
        return success(DataPermissionMenuEnums.Connections.checkAndSetFilter(user, DataPermissionActionEnums.Edit,
                () -> dataSourceService.updateConflictTaskAgents(request, user)));
    }

    @Operation(summary = "Batch update connection agent settings")
    @PatchMapping("batch-agent-settings")
    @Audited(value = AuditAction.DATASOURCE_UPDATE_AGENT, objectId = "#request.connectionIds")
    public ResponseMessage<BatchUpdateAgentSettingsResponse> batchUpdateAgentSettings(
            @RequestBody BatchUpdateAgentSettingsRequest request) {
        UserDetail userDetail = getLoginUser();
        BatchUpdateAgentSettingsResponse result = DataPermissionMenuEnums.Connections.checkAndSetFilter(
                userDetail,
                DataPermissionActionEnums.Edit,
                () -> dataSourceService.batchUpdateAgentSettings(request, userDetail)
        );
        return success(result);
    }

    /**
     * 根据条件查询数据源连接列表
     *
     * @param filterJson filterJson
     * @return DataSourceConnectionDto
     */
    @Operation(summary = "根据条件查询数据源连接列表")
    @GetMapping
    public ResponseMessage<Page<DataSourceConnectionDto>> find(@RequestParam(value = "filter", required = false) String filterJson,
                                                               @RequestParam(value = "noSchema", required = false) Boolean noSchema) {
        filterJson = replaceLoopBack(filterJson);
        NoSchemaFilter filter = JsonUtil.parseJson(filterJson, NoSchemaFilter.class);
        if (filter == null) {
            filter = new NoSchemaFilter();
        }

        if (noSchema == null) {
            noSchema = true;
            if (filter.getNoSchema() != null) {
                noSchema = filter.getNoSchema() == 1;
            } else if (filter.getFields() != null && filter.getFields().size() != 0) {
                Object schema = filter.getFields().get("schema");
                noSchema = (schema == null);
            }
        }

        UserDetail userDetail = getLoginUser();

        NoSchemaFilter finalFilter = filter;
        boolean finalNoSchema = noSchema;
        Page<DataSourceConnectionDto> result = DataPermissionMenuEnums.Connections.checkAndSetFilter(
                userDetail, DataPermissionActionEnums.View,
                () -> dataSourceService.list(finalFilter, finalNoSchema, userDetail));
        maskSslSecrets(result.getItems(), userDetail);
        return success(result);
    }

    @Operation(summary = "Find all connection <id:name>")
    @GetMapping("allConnections/{serverId}")
    public ResponseMessage<List<ConnectionWithName>> findAllConnections(@PathVariable("serverId") String serverId) {
        UserDetail userDetail = getLoginUser();
        return success(DataPermissionMenuEnums.Connections.checkAndSetFilter(userDetail, DataPermissionActionEnums.View, () -> dataSourceService.findAllConnections(serverId, getLoginUser())));
    }


    /**
     * 根据条件查询数据源连接列表
     *
     * @param filterJson filterJson
     * @return DataSourceConnectionDto
     */
    @Operation(summary = "根据条件查询数据源连接列表,不分页")
    @GetMapping("findAll")
    public ResponseMessage<List<AllDataSourceConnectionVo>> findAll(@RequestParam(value = "filter", required = false) String filterJson) {
        filterJson = replaceLoopBack(filterJson);
        NoSchemaFilter filter = JsonUtil.parseJson(filterJson, NoSchemaFilter.class);
        if (filter == null) {
            filter = new NoSchemaFilter();
        }
        Where where = filter.getWhere();
        if (where == null) {
            where = new Where();
            filter.setWhere(where);
        }
        if (!where.containsKey("createType")) {
            Map<String, Object> createTypeMap = new HashMap<>();
            createTypeMap.put("$ne", CreateTypeEnum.System);
            where.put("createType", createTypeMap);
        }

        //隐藏密码
        UserDetail userDetail = getLoginUser();
        Where finalWhere = filter.getWhere();
        List<DataSourceConnectionDto> dataSourceConnectionDtoList = DataPermissionMenuEnums.Connections.checkAndSetFilter(
                userDetail, DataPermissionActionEnums.View, () -> dataSourceService.findAll(finalWhere, userDetail));
        maskSslSecrets(dataSourceConnectionDtoList, userDetail);
        dataSourceService.buildPdkRealName(dataSourceConnectionDtoList, userDetail);
        List<AllDataSourceConnectionVo> allDataSourceConnectionVoList = BeanUtil.deepCloneList(dataSourceConnectionDtoList, AllDataSourceConnectionVo.class);
        return success(allDataSourceConnectionVoList);
    }


    /**
     * 根据条件查询数据源连接列表
     *
     * @param filterJson filterJson
     * @return DataSourceConnectionDto
     */
    @Operation(summary = "根据条件查询数据源连接列表,不分页")
    @GetMapping("listAll")
    public ResponseMessage<List<DataSourceConnectionDto>> logCollectorInfo(@RequestParam(value = "filter", required = false) String filterJson) {
        filterJson = replaceLoopBack(filterJson);
        NoSchemaFilter filter = JsonUtil.parseJson(filterJson, NoSchemaFilter.class);
        if (filter == null) {
            filter = new NoSchemaFilter();
        }

        Where where = filter.getWhere();
        if (where == null) {
            where = new Where();
            filter.setWhere(where);
        }
        if (!where.containsKey("createType")) {
            Map<String, Object> createTypeMap = new HashMap<>();
            createTypeMap.put("$ne", CreateTypeEnum.System);
            where.put("createType", createTypeMap);
        }

        UserDetail userDetail = getLoginUser();
        NoSchemaFilter finalFilter = filter;
        List<DataSourceConnectionDto> connections = DataPermissionMenuEnums.Connections.checkAndSetFilter(
                userDetail, DataPermissionActionEnums.View, () -> dataSourceService.listAll(finalFilter, userDetail));
        maskSslSecrets(connections, userDetail);
        return success(connections);
    }

    /**
     * Replace an existing model instance or insert a new one into the data source
     *
     * @param dataSource dataSource
     * @return DataSourceConnectionDto
     */
    @Operation(summary = "Replace an existing model instance or insert a new one into the data source")
    @PutMapping
    @Audited(value = AuditAction.DATASOURCE_UPDATE, objectId = "#dataSource.id", objectName = "#dataSource.name")
    public ResponseMessage<DataSourceConnectionDto> put(@RequestBody DataSourceConnectionDto dataSource) {
        UserDetail user = getLoginUser();
        return success(maskSslSecrets(dataSourceService.replaceOrInsert(dataSource, user), user));
    }


    /**
     * Check whether a model instance exists in the data source
     */
    @Operation(summary = "Check whether a model instance exists in the data source")
    @RequestMapping(value = "{id}", method = RequestMethod.HEAD)
    public ResponseMessage<HashMap<String, Boolean>> checkById(@PathVariable("id") String id) {
        long count = dataSourceService.count(Where.where("_id", MongoUtils.toObjectId(id)), getLoginUser());
        HashMap<String, Boolean> existsValue = new HashMap<>();
        existsValue.put("exists", count > 0);
        return success(existsValue);
    }

    /**
     * 给数据源连接修改资源分类
     *
     * @param updateTagsDto 数据源连接id列表
     * @return DataSourceConnectionDto
     */
    @Deprecated
    @Operation(summary = "给数据源连接修改资源分类")
    @PatchMapping("batchUpdateListtag")
    @Audited(value = AuditAction.DATASOURCE_UPDATE_TAGS, objectId = "#updateTagsDto.id")
    public ResponseMessage<DataSourceConnectionDto> updateTag(@RequestBody UpdateTagsDto updateTagsDto) {
        dataSourceService.updateTag(getLoginUser(), updateTagsDto);
        return success();
    }

    /**
     * 根据id查询数据源连接，需要判断用户id
     *
     * @param id id
     * @return DataSourceConnectionDto
     */
    @Operation(summary = "根据id查询数据源连接")
    @GetMapping("{id}")
    public ResponseMessage<DataSourceConnectionDto> findById(@PathVariable("id") String id, @RequestParam(value = "fields", required = false) String fieldsJson,
                                                             @RequestParam(value = "noSchema", required = false) String noSchema) {
			Field fields = parseField(fieldsJson);
			UserDetail userDetail = getLoginUser();
			boolean no = "1".equals(noSchema) || "true".equals(noSchema);
			DataSourceConnectionDto connectionDto = DataPermissionMenuEnums.Connections.checkAndSetFilter(
				userDetail,
				DataPermissionActionEnums.View,
				() -> dataSourceService.getById(toObjectId(id), fields, no, userDetail)
			);
			return success(maskSslSecrets(connectionDto, userDetail));
		}

    private static DataSourceConnectionDto maskSslSecrets(DataSourceConnectionDto connection, UserDetail user) {
        // TM marks access-code sessions after token validation. A request header cannot grant raw-key access.
        if (connection != null && !isAccessCodeSession(user)) {
            connection.setSslKey(maskSslMirror(connection.getSslKey()));
            connection.setSslPass(maskSslMirror(connection.getSslPass()));
            Map<String, Object> config = connection.getConfig();
            if (config != null) {
                connection.setConfig(redactSslConfig(config, false));
            }
        }
        return connection;
    }

    private static String maskSslMirror(String value) {
        return StringUtils.isBlank(value) ? value : SSL_KEY_MASK;
    }

    private static void maskSslSecrets(List<DataSourceConnectionDto> connections, UserDetail user) {
        if (connections != null) {
            connections.forEach(connection -> maskSslSecrets(connection, user));
        }
    }

    /**
     * Replace attributes for a model instance and persist it into the data source.
     *
     * @param dataSource dataSource
     * @return DataSourceConnectionDto
     */
    @Operation(summary = "Replace attributes for a model instance and persist it into the data source.")
    @PutMapping("{id}")
    @Audited(value = AuditAction.DATASOURCE_UPDATE, objectId = "#id")
    public ResponseMessage<DataSourceConnectionDto> replaceById(@PathVariable("id") String id, @RequestBody DataSourceConnectionDto dataSource) {
        UserDetail user = getLoginUser();
        Boolean submit = dataSource.getSubmit();
        dataSourceService.updateCheck(user, dataSource);
        DataSourceConnectionDto connectionDto = dataSourceService.replaceById(toObjectId(id), dataSource, user);
        dataSourceService.updateAfter(user, connectionDto, submit);
        return success(maskSslSecrets(connectionDto, user));
    }


    /**
     * Replace attributes for a model instance and persist it into the data source.
     *
     * @param dataSource dataSource
     * @return DataSourceConnectionDto
     */
    @Operation(summary = "Replace attributes for a model instance and persist it into the data source.")
    @PostMapping("{id}/replace")
    @Audited(value = AuditAction.DATASOURCE_UPDATE, objectId = "#id")
    public ResponseMessage<DataSourceConnectionDto> replaceById2(@PathVariable("id") String id, @RequestBody DataSourceConnectionDto dataSource) {
        UserDetail user = getLoginUser();
        Boolean submit = dataSource.getSubmit();
        dataSourceService.updateCheck(user, dataSource);
        DataSourceConnectionDto connectionDto = dataSourceService.replaceById(toObjectId(id), dataSource, user);
        dataSourceService.updateAfter(user, connectionDto, submit);
        return success(maskSslSecrets(connectionDto, user));
    }


    /**
     * 删除数据源连接
     *
     * @param id id
     */
    @Operation(summary = "删除数据源连接")
    @DeleteMapping("{id}")
    @Audited(value = AuditAction.DATASOURCE_DELETE, objectId = "#id")
    public ResponseMessage<Void> delete(HttpServletRequest request, @PathVariable("id") String id) {
        UserDetail userDetail = getLoginUser();
        ObjectId objectId = MongoUtils.toObjectId(id);
        dataPermissionCheckOfId(request, userDetail, objectId, DataPermissionActionEnums.Delete, () -> {
            dataSourceService.delete(userDetail, id);
            return null;
        });
        return success();
    }

    /**
     * Check whether a model instance exists in the data source
     *
     * @param id id
     * @return map
     */
    @Operation(summary = "Check whether a model instance exists in the data source")
    @GetMapping("{id}/exists")
    public ResponseMessage<HashMap<String, Boolean>> checkById1(@PathVariable("id") String id) {
        long count = dataSourceService.count(Where.where("_id", MongoUtils.toObjectId(id)), getLoginUser());
        HashMap<String, Boolean> existsValue = new HashMap<>();
        existsValue.put("exists", count > 0);
        return success(existsValue);
    }


    /**
     * 根据id查询数据源连接，需要判断用户id
     *
     * @param id id
     * @return DataSourceConnectionDto
     */
    @Operation(summary = "根据id查询数据源连接")
    @GetMapping("{id}/customQuery")
    public ResponseMessage<DataSourceConnectionDto> customQuery(@PathVariable("id") String id,
                                                                @RequestParam(value = "tableName", required = false) String tableName,
                                                                @RequestParam(value = "schema", required = false) Boolean schema) {
        UserDetail user = getLoginUser();
        return success(maskSslSecrets(dataSourceService.customQuery(toObjectId(id), tableName, schema, user), user));
    }


    /**
     * 根据条件查询数据源连接列表
     *
     * @param whereJson whereJson
     * @return map
     */
    @Operation(summary = "根据条件查询数据源连接列表")
    @GetMapping("count")
    public ResponseMessage<Map<String, Long>> count(
            @Parameter(in = ParameterIn.QUERY,
                    description = "Filter defining fields, where, sort, skip, and limit - must be a JSON-encoded string (`{\"where\":{\"something\":\"value\"},\"field\":{\"something\":true|false},\"sort\": [\"name desc\"],\"page\":1,\"size\":20}`)."
            )
            @RequestParam(value = "where", required = false) String whereJson) {
        Where parsedWhere = parseWhere(whereJson);
        Where finalWhere = parsedWhere != null ? parsedWhere : new Where();

        Map<String, Object> createTypeMap = new HashMap<>();
        createTypeMap.put("$ne", CreateTypeEnum.System);
        finalWhere.put("createType", createTypeMap);

        UserDetail userDetail = getLoginUser();
        long count = DataPermissionMenuEnums.Connections.checkAndSetFilter(
                userDetail, DataPermissionActionEnums.View, () -> dataSourceService.count(finalWhere, userDetail));


        HashMap<String, Long> returnMap = new HashMap<>();
        returnMap.put("count", count);

        return success(returnMap);
    }


    /**
     * Find first instance of the model matched by filter from the data source.
     *
     * @param filterJson filterJson
     * @return DataSourceConnectionDto
     */
    @Operation(summary = "Find first instance of the model matched by filter from the data source.")
    @GetMapping("findOne")
    public ResponseMessage<DataSourceConnectionDto> findOne(
            @Parameter(in = ParameterIn.QUERY,
                    description = "Filter defining fields, where, sort, skip, and limit - must be a JSON-encoded string (`{\"where\":{\"something\":\"value\"},\"field\":{\"something\":true|false},\"sort\": [\"name desc\"],\"page\":1,\"size\":20}`)."
            )
            @RequestParam(value = "filter", required = false) String filterJson) {
        filterJson = replaceLoopBack(filterJson);
        NoSchemaFilter filter = JsonUtil.parseJson(filterJson, NoSchemaFilter.class);
        if (filter == null) {
            filter = new NoSchemaFilter();
        }


        boolean noSchema = true;
        if (filter.getNoSchema() != null) {
            noSchema = filter.getNoSchema() == 1;
        } else if (filter.getFields() != null && filter.getFields().size() != 0) {
            Object schema = filter.getFields().get("schema");
            noSchema = (schema == null);
        }

        UserDetail userDetail = getLoginUser();
        NoSchemaFilter finalFilter = filter;
        boolean finalNoSchema = noSchema;
        DataSourceConnectionDto connection = DataPermissionMenuEnums.Connections.checkAndSetFilter(
                userDetail, DataPermissionActionEnums.View, () -> dataSourceService.findOne(finalFilter, userDetail, finalNoSchema));
        return success(maskSslSecrets(connection, userDetail));
    }

    /**
     * 复制数据源连接
     *
     * @param id id
     * @return DataSourceConnectionDto
     */
    @Operation(summary = "复制数据源")
    @PostMapping("{id}/copy")
    @Audited(value = AuditAction.DATASOURCE_COPY, objectId = "#id")
    public ResponseMessage<DataSourceConnectionDto> copy(@PathVariable("id") String id, HttpServletRequest request) {
        UserDetail userDetail = getLoginUser();
        ObjectId objectId = MongoUtils.toObjectId(id);
        DataSourceConnectionDto connectionDto = dataPermissionCheckOfId(request, userDetail, objectId, DataPermissionActionEnums.View, () -> {
            return dataSourceService.copy(userDetail, id, request.getRequestURI());
        });
        return success(maskSslSecrets(connectionDto, userDetail));
    }

    private <T> T dataPermissionUnAuth(DataPermissionActionEnums action) {
        throw new BizException(
                "insufficient.permissions",
                needAction(DataPermissionDataTypeEnums.Connections, Lists.newArrayList(action)),
                needAction(DataPermissionDataTypeEnums.Connections, Lists.newArrayList(action))
        );
    }

    private <T> T dataPermissionCheckOfId(HttpServletRequest request, UserDetail userDetail, ObjectId id, DataPermissionActionEnums actionEnums, Supplier<T> supplier) {
        id = Optional.ofNullable(DataPermissionHelper.signDecode(request, id.toHexString())).map(MongoUtils::toObjectId).orElse(id);
        return DataPermissionHelper.checkOfQuery(
                userDetail,
                DataPermissionDataTypeEnums.Connections,
                actionEnums,
                dataSourceService.dataPermissionFindById(id, new Field()),
                (dto) -> DataPermissionMenuEnums.Connections,
                supplier,
                () -> dataPermissionUnAuth(actionEnums)
        );
    }

    /**
     * Update instances of the model matched by {{where}} from the data source.
     *
     * @param whereJson whereJson
     * @return DataSourceConnectionDto
     */
    @Operation(summary = "Update instances of the model matched by {{where}} from the data source")
    @PostMapping("update")
    public ResponseMessage<Map<String, Long>> updateByWhere(@RequestParam("where") String whereJson, @RequestBody String reqBody) {
        Where where = parseWhere(whereJson);

        long count;
        UserDetail user = getLoginUser();
        if (reqBody.indexOf("\"$set\"") > 0 || reqBody.indexOf("\"$setOnInsert\"") > 0 || reqBody.indexOf("\"$unset\"") > 0) {
            Document updateDto = InstanceFactory.instance(JsonParser.class).fromJson(reqBody, Document.class);
            count = dataSourceService.upsertByWhere(where, updateDto, null, user);
        } else {
            DataSourceConnectionDto connectionDto = JsonUtil.parseJsonUseJackson(reqBody, DataSourceConnectionDto.class);
            count = dataSourceService.upsertByWhere(where, null, connectionDto, user);
        }
        HashMap<String, Long> countValue = new HashMap<>();
        countValue.put("count", count);
        return success(countValue);
    }
    @Operation(summary = "Update instances of the model matched by {{where}} from the data source")
    @PostMapping("module/update")
    public ResponseMessage<Map<String, Long>> refreshModel(@RequestParam("where") String whereJson, @RequestBody String reqBody) {
        Where where = parseWhere(whereJson);

        long count;
        UserDetail user = getLoginUser();
        if (reqBody.indexOf("\"$set\"") > 0 || reqBody.indexOf("\"$setOnInsert\"") > 0 || reqBody.indexOf("\"$unset\"") > 0) {
            Document updateDto = InstanceFactory.instance(JsonParser.class).fromJson(reqBody, Document.class);
            count = dataSourceService.refreshModel(where, updateDto, null, user);
        } else {
            DataSourceConnectionDto connectionDto = JsonUtil.parseJsonUseJackson(reqBody, DataSourceConnectionDto.class);
            count = dataSourceService.refreshModel(where, null, connectionDto, user);
        }
        HashMap<String, Long> countValue = new HashMap<>();
        countValue.put("count", count);
        return success(countValue);
    }

    /**
     * Update instances of the model matched by {{where}} from the data source.
     *
     * @param whereJson whereJson
     * @return DataSourceConnectionDto
     */
    @Operation(summary = "Update instances of the model matched by {{where}} from the data source")
    @PostMapping("not-change-last/update")
    public ResponseMessage<Map<String, Long>> updateByWhereNotChangeLast(@RequestParam("where") String whereJson, @RequestBody String reqBody) {
        Where where = parseWhere(whereJson);

        long count;
        UserDetail user = getLoginUser();
        if (reqBody.indexOf("\"$set\"") > 0 || reqBody.indexOf("\"$setOnInsert\"") > 0 || reqBody.indexOf("\"$unset\"") > 0) {
            Document updateDto = InstanceFactory.instance(JsonParser.class).fromJson(reqBody, Document.class);
            count = dataSourceService.upsertByWhere(where, updateDto, null, user);
        } else {
            DataSourceConnectionDto connectionDto = JsonUtil.parseJsonUseJackson(reqBody, DataSourceConnectionDto.class);
            count = dataSourceService.upsertByWhere(where, null, connectionDto, user);
        }
        HashMap<String, Long> countValue = new HashMap<>();
        countValue.put("count", count);
        return success(countValue);
    }


    /**
     * Update an existing model instance or insert a new one into the data source based on the where criteria.
     *
     * @param whereJson whereJson
     * @return DataSourceConnectionDto
     */
    @Operation(summary = "Update an existing model instance or insert a new one into the data source based on the where criteria.")
    @PostMapping("upsertWithWhere")
    public ResponseMessage<DataSourceConnectionDto> upsertByWhere(@RequestParam("where") String whereJson, @RequestBody DataSourceConnectionDto dataSource) {
        Where where = parseWhere(whereJson);
        UserDetail user = getLoginUser();
        return success(maskSslSecrets(dataSourceService.upsertByWhere(where, dataSource, user), user));
    }


    @GetMapping("distinct/{field}")
    public ResponseMessage<List<String>> distinct(@PathVariable String field) {
        return success(dataSourceService.distinct(field, getLoginUser()));
    }

    @GetMapping("databaseType")
    public ResponseMessage<List<String>> databaseType() {
        return success(dataSourceService.databaseType(getLoginUser()));
    }

    /**
     * 校验表是否属于某个数据库
     */
    @Operation(summary = " 校验表是否属于某个数据库")
    @PostMapping("validateTable")
    public ResponseMessage<ValidateTableVo> validateTable(@RequestBody ValidateTableParam validateTableParam) {
        return success(dataSourceService.validateTable(validateTableParam.getConnectionId(), validateTableParam.getTableList(), getLoginUser()));
    }

    /**
     *
     */
    @Operation(summary = " 批量修改所属类别")
    @PatchMapping("batchUpdateListtags")
    @Audited(value = AuditAction.DATASOURCE_UPDATE_TAGS, objectId = "#batchApplyListTagsParam.ids")
    public ResponseMessage<List<String>> batchUpdateListTags(@RequestBody BatchApplyListTagsParam batchApplyListTagsParam) {
        return success(metadataDefinitionService.batchApplyListTags("Connections", batchApplyListTagsParam, getLoginUser()));
    }

    /**
     * 现在除了 kafka, elasticsearch以外  都支持数据校验
     */
    @Operation(summary = "数据源支持功能列表")
    @GetMapping("supportList")
    public ResponseMessage<List> supportList() {
        return success(dataSourceService.supportList(getLoginUser()));
    }


    @PostMapping("connectionOptions/update")
    public ResponseMessage<Void> updateConnectionOptions(@RequestParam("where") String whereJson, @RequestBody String reqBody) {
        Where where = parseWhere(whereJson);
        if (reqBody.indexOf("\"$set\"") > 0 || reqBody.indexOf("\"$setOnInsert\"") > 0 || reqBody.indexOf("\"$unset\"") > 0) {
            Document updateDto = InstanceFactory.instance(JsonParser.class).fromJson(reqBody, Document.class);
            if (updateDto.get("$set") instanceof Map<?, ?> set && set.get("options") != null) {
                Object rawOptions = set.get("options");
                if (rawOptions instanceof Map<?, ?> optionsMap && optionsMap.get("timeZone") instanceof String tzStr) {
                    Map<Object, Object> normalized = new java.util.LinkedHashMap<>(optionsMap);
                    try {
                        normalized.put("timeZone", com.tapdata.tm.config.DefaultMongoConfig.parseStrictTimeZone(tzStr).getID());
                    } catch (IllegalArgumentException e) {
                        throw new BizException("IllegalArgument", e.getMessage());
                    }
                    rawOptions = normalized;
                }
                ConnectionOptions options = JsonUtil.parseJsonUseJackson(JsonUtil.toJson(rawOptions), new TypeReference<ConnectionOptions>() {
                });
                dataSourceService.updateConnectionOptions(MongoUtils.toObjectId((String) where.get("_id")), options, getLoginUser());
            }
        }
        return success();
    }

    @Operation(summary = "Find tasks referencing the current connection")
    @GetMapping("task/{id}/{limit}")
    public ResponseMessage<Map<String, Object>> findTaskByConnectionId(@PathVariable("id") String connectionId, @PathVariable("limit") int limit) {
        UserDetail loginUser = getLoginUser();
        Long total = dataSourceService.countTaskByConnectionId(connectionId, loginUser);
        Long logTotal = dataSourceService.countTaskByConnectionId(connectionId,"logCollector",loginUser);
        List<TaskDto> taskList = dataSourceService.findTaskByConnectionId(connectionId, limit, loginUser);
        List<TaskDto> logTaskList = dataSourceService.findTaskByConnectionId(connectionId, limit,"logCollector", loginUser);
        List<Document> items = taskList.stream()
                .map(task -> {
                    Document append = new Document("id", task.getId().toHexString())
                            .append("name", task.getName());
                    String syncType = Boolean.TRUE.equals(task.getShareCache()) ? TaskDto.SYNC_TYPE_MEM_CACHE : task.getSyncType();
                    append.append("syncType", syncType);
                    return append;
                }).collect(Collectors.toList());
        List<Document> logItems = logTaskList.stream()
                .map(task -> new Document("id", task.getId().toHexString())
                        .append("name", task.getName())
                        .append("syncType", task.getSyncType())).collect(Collectors.toList());
        items.addAll(logItems);
        Map<String, Object> result = new HashMap<String, Object>() {{
            put("items", items);
            put("total", total+logTotal);
        }};
        return success(result);
    }

    @Operation(summary = "Find logCollector tasks referencing the current connection")
    @GetMapping("logCollectorTask/{id}/{limit}")
    public ResponseMessage<Map<String, Object>> findLogCollectorTaskByConnectionId(@PathVariable("id") String connectionId, @PathVariable("limit") int limit) {
        UserDetail loginUser = getLoginUser();
        Long total = dataSourceService.countTaskByConnectionId(connectionId, TaskDto.SYNC_TYPE_LOG_COLLECTOR, loginUser);
        List<TaskDto> taskList = dataSourceService.findTaskByConnectionId(connectionId, limit, TaskDto.SYNC_TYPE_LOG_COLLECTOR, loginUser);
        List<Document> items = taskList.stream()
                .map(task -> new Document("id", task.getId().toHexString())
                        .append("name", task.getName())
                        .append("syncType", task.getSyncType())).collect(Collectors.toList());
        Map<String, Object> result = new HashMap<String, Object>() {{
            put("items", items);
            put("total", total);
        }};
        return success(result);
    }

    @Operation(summary = "Connection statistics api")
    @GetMapping("/stats")
    public ResponseMessage<ConnectionStats> stats() {

        return success(dataSourceService.stats(getLoginUser()));
    }

    @Operation(summary = "Get database types and PDK hashes")
    @GetMapping("/databaseTypes")
    public ResponseMessage<List<Map<String, String>>> getDatabaseTypes() {
        return success(dataSourceService.getDatabaseTypes(getLoginUser()));
    }

    @Operation(summary = "加载部分表")
    @PostMapping("load/part/tables/{connectionId}")
    public ResponseMessage<Void> loadPartTables(@PathVariable("connectionId") String connectionId, @RequestBody String param) {
        List<TapTable> tables = InstanceFactory.instance(JsonParser.class).fromJson(param, new TypeHolder<List<TapTable>>() {});

        DataSourceConnectionDto connectionDto = dataSourceService.findById(new ObjectId(connectionId));
        Assert.notNull(connectionDto, "connection is empty");

        UserDetail userDetail = userService.loadUserById(new ObjectId(connectionDto.getUserId()));

        dataSourceService.loadPartTables(connectionId, tables, userDetail);
        return success();

    }

    @Operation(summary = "加载部分表")
    @PostMapping("load/part/tablesByName/{connectionId}")
    public ResponseMessage<Void> loadPartTablesByName(@PathVariable("connectionId") String connectionId,@RequestBody List<String> param) {

        DataSourceConnectionDto connectionDto = dataSourceService.findById(new ObjectId(connectionId));
        Assert.notNull(connectionDto, "connection is empty");

        UserDetail userDetail = userService.loadUserById(new ObjectId(connectionDto.getUserId()));

        dataSourceService.loadPartTablesByName(connectionId, param, userDetail);
        return success();

    }

    @Operation(summary = "Get connection heartbeat task")
    @GetMapping("/{id}/heartbeat-task")
    public ResponseMessage<Set<String>> getConnectionHeartbeatTask(@PathVariable("id") String connectionId) {
        Set<String> taskIds = new HashSet<>();
        List<TaskDto> tasks = taskService.findHeartbeatByConnectionId(connectionId, "_id");
        if (null != tasks) {
            for (TaskDto dto : tasks) {
                taskIds.add(dto.getId().toHexString());
            }
        }
        return success(taskIds);
    }


    @Operation(summary = "添加数据源连接")
    @PostMapping("/addConnection")
    @Audited(value = AuditAction.DATASOURCE_CREATE, objectId = "#result", objectName = "#connection.name")
    public ResponseMessage<String> addConnection(@RequestBody DataSourceConnectionDto connection) {
        connection.setId(null);
        DataSourceConnectionDto dataSourceConnectionDto =  dataSourceService.addConnection(connection, getLoginUser());
        return success(dataSourceConnectionDto.getId().toHexString());
    }

    @Operation(summary = "根据连接ID查找数据源正在使用外存的任务")
    @GetMapping("{id}/usingDigginTaskByConnectionId")
    public ResponseMessage<Map<String, Object>>getUsingDigginTaskByConnectionId(@PathVariable("id") String id) {
        UserDetail userDetail = getLoginUser();
        List<TaskDto> tasks = dataSourceService.findUsingDigginTaskByConnectionId(id,userDetail);
        Long total = dataSourceService.countUsingDigginTaskByConnectionId(id,userDetail);
        Map<String, Object> result = new HashMap<String, Object>() {{
            put("items", tasks);
            put("total", total);
        }};
        return success(result);
    }

    @Operation(summary = "Update partial schema with schemaVersion")
    @PostMapping("update-partial-schema/update")
    public ResponseMessage<Map<String, Object>> updatePartialSchema(@RequestParam("where") String whereJson, @RequestBody String reqBody) {
        String resultKey = "count";
        Map<String, Object> result = new HashMap<>();
        result.put(resultKey, 0);

        Where where = parseWhere(whereJson);
        if (null == where) return success(result);

        String id = (String) where.get("_id");
        if (StringUtils.isBlank(id)) return success(result);
        String fromSchemaVersion = (String) where.get(DataSourceConnectionDto.FIELD_SCHEMA_VERSION);
        if (StringUtils.isBlank(fromSchemaVersion)) return success(result);

        Document updateDoc = Optional.ofNullable(reqBody)
            .map(jsonStr -> InstanceFactory.instance(JsonParser.class).fromJson(reqBody, Document.class))
            .map(doc -> {
                Object setObj = doc.get("$set");
                if (null != setObj) {
                    String setJson = JsonUtil.toJsonUseJackson(setObj);
                    return JsonUtil.parseJsonUseJackson(setJson, new TypeReference<Document>() {
                    });
                }
                return null;
            }).orElse(null);
        if (null == updateDoc) return success(result);

        String filters = updateDoc.getString(DataSourceConnectionDto.FIELD_PARTIAL_UPDATE_FILTER);
        String loadFieldsStatus = updateDoc.getString(DataSourceConnectionDto.FIELD_LOAD_FIELDS_STATUS);
        if (StringUtils.isBlank(loadFieldsStatus)) return success(result);
        String toSchemaVersion = updateDoc.getString(DataSourceConnectionDto.FIELD_SCHEMA_VERSION);
        if (StringUtils.isBlank(toSchemaVersion)) return success(result);
        Long lastUpdate = updateDoc.getLong(DataSourceConnectionDto.FIELD_LAST_UPDATE);
        if (null == lastUpdate) return success(result);

        UserDetail user = getLoginUser();
        result.put(resultKey, dataSourceService.updatePartialSchema(id, loadFieldsStatus, lastUpdate, fromSchemaVersion, toSchemaVersion, filters, user));
        return success(result);
    }
    @Operation(summary = "数据源导出")
    @GetMapping("batch/load")
    @Audited(value = AuditAction.DATASOURCE_EXPORT, objectId = "#connectionId")
    public void batchLoadTasks(@RequestParam("connectionId") List<String> connectionId, HttpServletResponse response) {
        UserDetail loginUser = getLoginUser();
        DataPermissionMenuEnums.Connections.checkAndSetFilter(
                loginUser, DataPermissionActionEnums.View,
                () -> {
                    dataSourceService.batchLoadConnection(response, connectionId, loginUser);
                    return null;
                });
    }

    @Operation(summary = "数据源导入")
    @PostMapping(path = "batch/import", consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    @Audited(value = AuditAction.DATASOURCE_IMPORT, summary = "#file.originalFilename")
    public ResponseMessage<Void> upload(@RequestParam(value = "file") MultipartFile file,
                                        @RequestParam(value = "importMode", required = false, defaultValue = "import_as_copy") String importMode,
                                        @RequestParam(value = "listtags", required = false) String listtags) throws IOException {
        List<String> tags = Lists.newArrayList();
        if (org.apache.commons.lang3.StringUtils.isNoneBlank(listtags)) {
            tags = JSON.parseArray(listtags, String.class);
        }

        ImportModeEnum importModeEnum = ImportModeEnum.fromValue(importMode);
        dataSourceService.batchUpConnection(file,getLoginUser(),importModeEnum,tags);
        return success();
    }
}
