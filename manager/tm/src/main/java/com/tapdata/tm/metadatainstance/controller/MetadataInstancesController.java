package com.tapdata.tm.metadatainstance.controller;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.date.DateUtil;
import com.tapdata.tm.base.controller.BaseController;
import com.tapdata.tm.base.dto.Field;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.commons.schema.*;
import com.tapdata.tm.commons.schema.bean.SourceDto;
import com.tapdata.tm.commons.schema.bean.Table;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.discovery.bean.DiscoveryFieldDto;
import com.tapdata.tm.inspect.service.InspectService;
import com.tapdata.tm.metadataInstancesCompare.param.MetadataInstancesApplyParam;
import com.tapdata.tm.metadataInstancesCompare.service.MetadataInstancesCompareService;
import com.tapdata.tm.metadatainstance.bean.MultiPleTransformReq;
import com.tapdata.tm.metadatainstance.bean.NodeInfoPage;
import com.tapdata.tm.metadatainstance.dto.*;
import com.tapdata.tm.metadatainstance.dto.DataType2TapTypeDto;
import com.tapdata.tm.metadatainstance.dto.MigrateResetTableDto;
import com.tapdata.tm.metadatainstance.dto.MigrateTableInfoDto;
import com.tapdata.tm.metadatainstance.param.ClassificationParam;
import com.tapdata.tm.metadatainstance.param.TablesSupportInspectParam;
import com.tapdata.tm.metadatainstance.service.MetaMigrateService;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.metadatainstance.vo.*;
import com.tapdata.tm.module.dto.ModulesDto;
import com.tapdata.tm.modules.service.ModulesService;
import com.tapdata.tm.utils.GZIPUtil;
import com.tapdata.tm.utils.MetadataUtil;
import com.tapdata.tm.utils.MongoUtils;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.enums.ParameterIn;
import io.swagger.v3.oas.annotations.tags.Tag;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapType;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.http.MediaType;
import com.tapdata.tm.module.entity.Path;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.multipart.MultipartFile;
import org.springframework.web.multipart.MultipartHttpServletRequest;

import jakarta.servlet.ServletOutputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.net.BindException;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.stream.Collectors;

import static com.tapdata.tm.ds.utils.DataSourceServiceUtil.isAccessCodeSession;


/**
 * @Author: Zed
 * @Date: 2021/09/11
 * @Description:
 */
@Tag(name = "MetadataInstances", description = "数据源模型相关接口")
@RestController
@RequestMapping("api/MetadataInstances")
@Slf4j
@Setter(onMethod_ = {@Autowired})
public class MetadataInstancesController extends BaseController {
    private MetadataInstancesService metadataInstancesService;
    private ModulesService modulesService;
    private InspectService inspectService;
    private MetaMigrateService metaMigrateService;
    private MetadataInstancesCompareService metadataInstancesCompareService;
    @Autowired(required = false)
    private com.tapdata.tm.permissions.service.ObjectAccessGuard objectAccessGuard;

    private static MetadataInstancesDto withoutSourceCredentials(MetadataInstancesDto metadata, UserDetail user) {
        if (metadata == null || isAccessCodeSession(user)) {
            return metadata;
        }
        // Mask the HTTP response copy so internal consumers retain the stored metadata.
        MetadataInstancesDto response = BeanUtil.copyProperties(metadata, MetadataInstancesDto.class);
        response.setHistories(withoutSourceCredentials(metadata.getHistories(), user));
        response.setCollections(withoutSourceCredentials(metadata.getCollections(), user));
        response.setSource(withoutSourceCredentials(metadata.getSource()));
        return response;
    }

    private static SourceDto withoutSourceCredentials(SourceDto original) {
        if (original == null) {
            return null;
        }
        SourceDto source = BeanUtil.copyProperties(original, SourceDto.class);
        source.setSslKey(null);
        source.setSslPass(null);
        source.setDatabase_password(null);
        source.setPlain_password(null);
        source.setDatabase_password_1(null);
        source.setDatabase_uri(null);
        source.setMqPassword(null);
        source.setJiraPassword(null);
        source.setConnectionUrl(null);
        source.setUrl_info(null);
        source.setEditorData(null);
        return source;
    }

    private static List<MetadataInstancesDto> withoutSourceCredentials(List<MetadataInstancesDto> metadata, UserDetail user) {
        if (metadata == null || isAccessCodeSession(user)) {
            return metadata;
        }
        return metadata.stream().map(item -> withoutSourceCredentials(item, user)).collect(Collectors.toList());
    }

    private static List<MetadataInstancesVo> withoutInspectSourceCredentials(List<MetadataInstancesVo> metadata, UserDetail user) {
        if (metadata == null || isAccessCodeSession(user)) {
            return metadata;
        }
        return metadata.stream().map(item -> {
            if (item.getSource() == null) {
                return item;
            }
            MetadataInstancesVo response = BeanUtil.copyProperties(item, MetadataInstancesVo.class);
            SourceVo source = BeanUtil.copyProperties(item.getSource(), SourceVo.class);
            source.setSslKey(null);
            source.setSslPass(null);
            source.setDatabase_password(null);
            source.setPlain_password(null);
            source.setDatabase_password_1(null);
            source.setDatabase_uri(null);
            source.setMqPassword(null);
            source.setJiraPassword(null);
            source.setConnectionUrl(null);
            source.setUrl_info(null);
            source.setEditorData(null);
            source.setConfig(null);
            response.setSource(source);
            return response;
        }).collect(Collectors.toList());
    }

    /**
     * 新增元数据
     */
    @Operation(summary = "新增元数据")
    @PostMapping
    public ResponseMessage<MetadataInstancesDto> save(@RequestBody MetadataInstancesDto metadataInstances) {
        metadataInstances.setId(null);
        UserDetail user = getLoginUser();
        return success(withoutSourceCredentials(metadataInstancesService.save(metadataInstances, user), user));
    }

    /**
     * Patch an existing model instance or insert a new one into the data source
     *
     * @param metadataInstances metadataInstances
     * @return MetadataInstancesDto
     */
    @Operation(summary = "Patch an existing model instance or insert a new one into the data source")
    @PatchMapping()
    public ResponseMessage<MetadataInstancesDto> update(@RequestBody MetadataInstancesDto metadataInstances) {
        UserDetail user = getLoginUser();
        return success(withoutSourceCredentials(metadataInstancesService.save(metadataInstances, user), user));
    }


    /**
     *
     */
    @Operation(summary = " ")
    @GetMapping
    public ResponseMessage<Page<MetadataInstancesDto>> find(@RequestParam(value = "filter", required = false) String filterJson) {
        Filter filter = parseFilter(filterJson);
        if (filter == null) {
            filter = new Filter();
        }
        UserDetail user = getLoginUser();
        Page<MetadataInstancesDto> result = metadataInstancesService.list(filter, user);
        return success(isAccessCodeSession(user) ? result
                : new Page<>(result.getTotal(), withoutSourceCredentials(result.getItems(), user)));
    }


    /**
     * 数据校验的时候调用该接口，获取表和字段等校验条件
     *
     * @param filterJson filter
     * @return List<MetadataInstancesVo>
     */
    @Operation(summary = "数据校验的时候调用该接口，获取表和字段等校验条件")
    @GetMapping("findInspect")
    public ResponseMessage<List<MetadataInstancesVo>> findInspect(@RequestParam(value = "filter", required = false) String filterJson) {
        Filter filter = parseFilter(filterJson);
        if (filter == null) {
            filter = new Filter();
        }
        UserDetail user = getLoginUser();
        return success(withoutInspectSourceCredentials(metadataInstancesService.findInspect(filter, user), user));
    }


    /**
     * findInspect  传过来的参数长度太长，导致get请求报错，统一改为post请求
     *
     * @return List<MetadataInstancesVo>
     */
    @RequestMapping(value = "findInspectPost",
            method = RequestMethod.POST,
            consumes = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public ResponseMessage<List<MetadataInstancesVo>> findInspectPost(HttpServletRequest request) throws IOException {
        String filterJson = request.getReader().lines().collect(Collectors.joining(System.lineSeparator()));
        Filter filter = parseFilter(filterJson);
        if (filter == null) {
            filter = new Filter();
        }
        UserDetail user = getLoginUser();
        return success(withoutInspectSourceCredentials(metadataInstancesService.findInspect(filter, user), user));
    }

    @GetMapping("node/schema")
    public ResponseMessage<List<MetadataInstancesDto>> findByNodeId(@RequestParam("nodeId") String nodeId,
                                                                    @RequestParam(value = "fields", required = false) List<String> fields) {

        UserDetail user = getLoginUser();
        List<MetadataInstancesDto> metadataInstancesDtos = metadataInstancesService.findByNodeId(nodeId, fields, user, null);
        if (CollectionUtils.isNotEmpty(metadataInstancesDtos)) {
            for (MetadataInstancesDto metadataInstancesDto : metadataInstancesDtos) {
                ////页面显示排序问题处理
                MetadataInstancesDto.sortField(metadataInstancesDto.getFields());
            }
        }
        return success(withoutSourceCredentials(metadataInstancesDtos, user));
    }

    @GetMapping("nodes/schema-map")
    @Operation(summary = "根据节点ID数组获取节点Schema的Map")
    public ResponseMessage<Map<String, List<MetadataInstancesDto>>> getNodeSchemaMapByIds(@RequestParam("nodeIds") List<String> nodeIds,
                                                                    @RequestParam(value = "fields", required = false) List<String> fields) {

        UserDetail user = getLoginUser();
        Map<String, List<MetadataInstancesDto>> metadataInstancesMap = metadataInstancesService.findByNodeIds(nodeIds, fields, user, null);
        if (isAccessCodeSession(user)) {
            return success(metadataInstancesMap);
        }
        Map<String, List<MetadataInstancesDto>> visible = new LinkedHashMap<>();
        metadataInstancesMap.forEach((key, items) -> visible.put(key, withoutSourceCredentials(items, user)));
        return success(visible);
    }

    @GetMapping("node/filterTypeList")
    public ResponseMessage<Set<String>> getTypeFilter(@RequestParam("nodeId") String nodeId) {
        return success(metadataInstancesService.getTypeFilter(nodeId,getLoginUser()));
    }

    @GetMapping("node/schemaPage")
    @Operation(summary = "目标节点表详情接口")
    public ResponseMessage<NodeInfoPage> findPageByNodeId(@RequestParam("nodeId") String nodeId,
                                                          @RequestParam(value = "tableFilter", required = false) String tableFilter,
                                                          @Parameter(description = "目标表筛选项，updateEx筛选更新条件异常，transformEx筛选推演异常，默认空查全部表")
                                                          @RequestParam(value = "filterType", required = false) String filterType,
                                                          @RequestParam(value = "fields", required = false) List<String> fields,
                                                          @RequestParam(value = "page", defaultValue = "1") Integer page,
                                                          @RequestParam(value = "pageSize", defaultValue = "0") Integer pageSize) {
        UserDetail user = getLoginUser();
        Page<MetadataInstancesDto> data = metadataInstancesService.findByNodeId(nodeId, fields, user, null, tableFilter, filterType, page, pageSize);
        if (CollectionUtils.isNotEmpty(data.getItems())) {
            for (MetadataInstancesDto metadataInstancesDto : data.getItems()) {
                ////页面显示排序问题处理
                MetadataInstancesDto.sortField(metadataInstancesDto.getFields());
            }
        }

        long updateExNum = metadataInstancesService.countUpdateExNum(nodeId);
        long transformExNum = metadataInstancesService.countTransformExNum(nodeId);
        long wholeNum = metadataInstancesService.countTotalNum(nodeId);

        return success(new NodeInfoPage(data.getTotal(), withoutSourceCredentials(data.getItems(), user), wholeNum, updateExNum, transformExNum));
    }

    @GetMapping("node/oldSchema")
    public ResponseMessage<List<Table>> findOldByNodeId(@RequestParam(value = "filter", required = false) String filterJson) {
        Filter filter = parseFilter(filterJson);
        return success(metadataInstancesService.findOldByNodeId(filter, getLoginUser()));
    }

    @GetMapping("node/tableMap")
    public ResponseMessage<Map<String, String>> findTableMapByNodeId(@RequestParam(value = "filter", required = false) String filterJson) {
        Filter filter = parseFilter(filterJson);
        log.info("query table map, filter = {}", filter);
        Map<String, String> tableMap = metadataInstancesService.findTableMapByNodeId(filter);
        log.info("the end of query table map, filter = {}, result = {}", filter, tableMap);
        return success(tableMap);
    }

    @GetMapping("node/heartbeatQualifiedName")
    public ResponseMessage<String> findHeartbeatQualifiedNameByNodeId(@RequestParam(value = "filter", required = false) String filterJson) {
        Filter filter = parseFilter(filterJson);
        return success(metadataInstancesService.findHeartbeatQualifiedNameByNodeId(filter, getLoginUser()));
    }


    /**
     * Replace an existing model instance or insert a new one into the data source
     *
     * @param metadataInstances
     * @return
     */
    @Operation(summary = "Replace an existing model instance or insert a new one into the data source")
    @PutMapping
    public ResponseMessage<MetadataInstancesDto> put(@RequestBody MetadataInstancesDto metadataInstances) {
        UserDetail user = getLoginUser();
        return success(withoutSourceCredentials(metadataInstancesService.replaceOrInsert(metadataInstances, user), user));
    }


    /**
     * Check whether a model instance exists in the data source
     *
     * @return
     */
    @Operation(summary = "Check whether a model instance exists in the data source")
    @RequestMapping(value = "{id}", method = RequestMethod.HEAD)
    public ResponseMessage<HashMap<String, Boolean>> checkById(@PathVariable("id") String id) {
        long count = metadataInstancesService.count(Where.where("_id", MongoUtils.toObjectId(id)), getLoginUser());
        HashMap<String, Boolean> existsValue = new HashMap<>();
        existsValue.put("exists", count > 0);
        return success(existsValue);
    }

    /**
     * 修改元数据
     * 编辑字段的时候用到
     */
    @Operation(summary = "修改元数据")
    @PatchMapping("{id}")
    public ResponseMessage<MetadataInstancesDto> updateById(@PathVariable("id") String id, @RequestBody MetadataInstancesDto metadataInstances) {
        ObjectId objectId = MongoUtils.toObjectId(id);
        UserDetail user = getLoginUser();
        return success(withoutSourceCredentials(metadataInstancesService.modifyById(objectId, metadataInstances, user), user));
    }


    /**
     * Find a model instance by {{id}} from the data source
     *
     * @param fieldsJson
     * @return
     */
    @Operation(summary = "Find a model instance by {{id}} from the data source")
    @GetMapping("{id}")
    public ResponseMessage<MetadataInstancesDto> findById(@PathVariable("id") String id,
                                                          @RequestParam(value = "fields", required = false) String fieldsJson) {
        Field fields = parseField(fieldsJson);
        UserDetail user = getLoginUser();
        return success(withoutSourceCredentials(metadataInstancesService.queryById(MongoUtils.toObjectId(id), fields, user), user));
    }


    /**
     * 获取某个数据库的表
     *
     * @param fieldsJson
     * @return
     */
    @Operation(summary = "Find a model instance by {{id}} from the data source")
    @GetMapping("findTablesById/{id}")
    public ResponseMessage<TableListVo> findTablesById(@PathVariable("id") String id,
                                                       @RequestParam(value = "fields", required = false) String fieldsJson) {
        UserDetail user = getLoginUser();
        TableListVo tables = metadataInstancesService.findTablesById(id);
        if (tables == null || isAccessCodeSession(user)) {
            return success(tables);
        }
        TableListVo response = BeanUtil.copyProperties(tables, TableListVo.class);
        response.setSource(withoutSourceCredentials(tables.getSource()));
        response.setHistories(withoutSourceCredentials(tables.getHistories(), user));
        return success(response);
    }

    /**
     * Replace attributes for a model instance and persist it into the data source.
     *
     * @param metadataInstances
     * @return
     */
    @Deprecated
    @Operation(summary = "Replace attributes for a model instance and persist it into the data source.")
    @PutMapping("{id}")
    public ResponseMessage<MetadataInstancesDto> replceById(@PathVariable("id") String id, @RequestBody MetadataInstancesDto metadataInstances) {
        UserDetail user = getLoginUser();
        return success(withoutSourceCredentials(metadataInstancesService.replaceById(MongoUtils.toObjectId(id), metadataInstances, user), user));
    }

    /**
     * Replace attributes for a model instance and persist it into the data source.
     *
     * @param metadataInstances
     * @return
     */
    @Deprecated
    @Operation(summary = "Replace attributes for a model instance and persist it into the data source.")
    @PostMapping("{id}/replace")
    public ResponseMessage<MetadataInstancesDto> replaceById2(@PathVariable("id") String id, @RequestBody MetadataInstancesDto metadataInstances) {
        UserDetail user = getLoginUser();
        return success(withoutSourceCredentials(metadataInstancesService.replaceById(MongoUtils.toObjectId(id), metadataInstances, user), user));
    }


    /**
     * Delete a model instance by {{id}} from the data source
     *
     * @param id
     * @return
     */
    @Operation(summary = "Delete a model instance by {{id}} from the data source")
    @DeleteMapping("{id}")
    public ResponseMessage<Void> delete(@PathVariable("id") String id) {
        metadataInstancesService.deleteById(MongoUtils.toObjectId(id), getLoginUser());
        return success();
    }

    /**
     * Check whether a model instance exists in the data source
     *
     * @param id
     * @return
     */
    @Operation(summary = "Check whether a model instance exists in the data source")
    @GetMapping("{id}/exists")
    public ResponseMessage<HashMap<String, Boolean>> checkById1(@PathVariable("id") String id) {
        long count = metadataInstancesService.count(Where.where("_id", MongoUtils.toObjectId(id)), getLoginUser());
        HashMap<String, Boolean> existsValue = new HashMap<>();
        existsValue.put("exists", count > 0);
        return success(existsValue);
    }

    /**
     * Count instances of the model matched by where from the data source
     *
     * @param whereJson
     * @return
     */
    @Operation(summary = "Count instances of the model matched by where from the data source")
    @GetMapping("count")
    public ResponseMessage<HashMap<String, Long>> count(@RequestParam("where") String whereJson) {
        Where where = parseWhere(whereJson);
        if (where == null) {
            where = new Where();
        }
        long count = metadataInstancesService.count(where, getLoginUser());
        HashMap<String, Long> countValue = new HashMap<>();
        countValue.put("count", count);
        return success(countValue);
    }

    /**
     * Find first instance of the model matched by filter from the data source.
     *
     * @param filterJson
     * @return
     */
    @Operation(summary = "Find first instance of the model matched by filter from the data source.")
    @GetMapping("findOne")
    public ResponseMessage<MetadataInstancesDto> findOne(
            @Parameter(in = ParameterIn.QUERY,
                    description = "Filter defining fields, where, sort, skip, and limit - must be a JSON-encoded string (`{\"where\":{\"something\":\"value\"},\"field\":{\"something\":true|false},\"sort\": [\"name desc\"],\"page\":1,\"size\":20}`)."
            )
            @RequestParam(value = "filter", required = false) String filterJson) {
        Filter filter = parseFilter(filterJson);
        if (filter == null) {
            filter = new Filter();
        }
        UserDetail user = getLoginUser();
        return success(withoutSourceCredentials(metadataInstancesService.queryByOne(filter, user), user));
    }

    /**
     * Update instances of the model matched by {{where}} from the data source.
     *
     * @param whereJson where
     * @return map
     */
    @Operation(summary = "Update instances of the model matched by {{where}} from the data source")
    @PostMapping("update")
    public ResponseMessage<Map<String, Long>> updateByWhere(@RequestParam("where") String whereJson, @RequestBody String reqBody) {
        Where where = parseWhere(whereJson);
        UserDetail user = getLoginUser();
        Document body = Document.parse(reqBody);
        if (!body.containsKey("$set") && !body.containsKey("$setOnInsert") && !body.containsKey("$unset")) {
            Document _body = new Document();
            _body.put("$set", body);
            body = _body;
        }
        long count = metadataInstancesService.updateByWhere(where, body, user);

        HashMap<String, Long> countValue = new HashMap<>();
        countValue.put("count", count);
        return success(countValue);
    }

    /**
     * Update an existing model instance or insert a new one into the data source based on the where criteria.
     *
     * @param whereJson
     * @return
     */
    @Operation(summary = "Update an existing model instance or insert a new one into the data source based on the where criteria.")
    @PostMapping("upsertWithWhere")
    public ResponseMessage<MetadataInstancesDto> upsertByWhere(@RequestParam("where") String whereJson, @RequestBody MetadataInstancesDto metadataInstances) {
        Where where = parseWhere(whereJson);
        UserDetail user = getLoginUser();
        return success(withoutSourceCredentials(metadataInstancesService.upsertByWhere(where, metadataInstances, user), user));
    }


    /**
     * 查询jobstat
     *
     * @param skip
     * @param limit
     * @return
     */
    @Operation(summary = "query job stats")
    @GetMapping("jobStats")
    public ResponseMessage<List<MetadataInstancesDto>> jobStats(@RequestParam(value = "skip", required = false, defaultValue = "0") long skip,
                                                                @RequestParam(value = "limit", required = false, defaultValue = "20") int limit) {
        return success(metadataInstancesService.jobStats(skip, limit));
    }


    @Operation(summary = "query schema")
    @GetMapping("schema")
    public ResponseMessage<List<MetadataInstancesDto>> schema(@RequestParam("filter") String filterJson) {
        Filter filter = parseFilter(filterJson);
        UserDetail user = getLoginUser();
        return success(withoutSourceCredentials(metadataInstancesService.schema(filter, user), user));
    }

    @GetMapping("{id}/lienage")
    public ResponseMessage<List<MetadataInstancesDto>> lienage(@PathVariable("id") String id) {
        UserDetail user = getLoginUser();
        return success(withoutSourceCredentials(metadataInstancesService.lienage(id), user));
    }

    @GetMapping("compareHistory")
    public ResponseMessage<MetadataUtil.CompareResult> compareHistory(@RequestParam("id") String id, @RequestParam("historyVersion") int historyVersion) {
        return success(metadataInstancesService.compareHistory(MongoUtils.toObjectId(id), historyVersion));
    }

    @GetMapping("tableConnection")
    public ResponseMessage<List<MetadataInstancesDto>> tableConnection(@RequestParam("name") String name) {
        UserDetail user = getLoginUser();
        return success(withoutSourceCredentials(metadataInstancesService.tableConnection(name, user), user));
    }

    /**
     * @param map
     * @return
     */
    @PatchMapping("classifications")
    public ResponseMessage<Map<String, Object>> classifications(@RequestBody Map<String, List<ClassificationParam>> map) {
        List<ClassificationParam> classificationParamList = map.get("metadatas");
        return success(metadataInstancesService.classifications(classificationParamList));
    }


    /**
     * 创建任务的时候，调用该接口，获取表的字段信息
     * isTarget 目前没有用
     *
     * @return
     */
    @GetMapping("originalData")
    public ResponseMessage<List<MetadataInstancesDto>> originalData(@RequestParam(value = "isTarget", required = false) String isTarget,
                                                                    @RequestParam("qualified_name") String qualified_name) {
        UserDetail user = getLoginUser();
        return success(withoutSourceCredentials(metadataInstancesService.originalData(isTarget, qualified_name, user), user));
    }

    @GetMapping("tables")
    public ResponseMessage<List<String>> tables(String connectionId, @RequestParam(value = "sourceType", defaultValue = "SOURCE") String sourceType) {
        if (objectAccessGuard != null) {
            objectAccessGuard.requireConnectionView(getLoginUser(), connectionId);
        }
        return success(metadataInstancesService.tables(connectionId, sourceType));
    }


    @GetMapping("tablesValue")
    public ResponseMessage<List<Map<String, String>>> tablesValue(String connectionId, @RequestParam(value = "sourceType", defaultValue = "SOURCE") String sourceType) {
        if (objectAccessGuard != null) {
            objectAccessGuard.requireConnectionView(getLoginUser(), connectionId);
        }
        return success(metadataInstancesService.tableValues(connectionId, sourceType));
    }

    @GetMapping("page-tables")
    public ResponseMessage<Page<Map<String, Object>>> pageTables(
            @RequestParam(value = "connectionId") String connectionId // 连接编号
            , @RequestParam(value = "sourceType", defaultValue = "SOURCE") String sourceType // 源类型
            , @RequestParam(value = "keyword", required = false) String keyword // 过滤关键字
            , @RequestParam(value = "regex", required = false) String regex // 过滤表达式
            , @RequestParam(value = "skip", required = false, defaultValue = "0") Integer skip // 偏移量，默认：0
            , @RequestParam(value = "limit", required = false, defaultValue = "20") Integer limit // 页大小，默认：20（小于1为不分页）
    ) {
        if (objectAccessGuard != null) {
            objectAccessGuard.requireConnectionView(getLoginUser(), connectionId);
        }
        // keyword 和 regex 只能有一个生效或都不生效
        if (null == regex || regex.isEmpty()) {
            if (null != keyword && !keyword.isEmpty()) {
                regex = MongoUtils.replaceLike(keyword);
            } else {
                regex = null;
            }
        }
        return success(metadataInstancesService.pageTables(connectionId, sourceType, regex, skip, limit, null));
    }

    @GetMapping("partition/page-tables")
    public ResponseMessage<Page<Map<String, Object>>> pageTablesOfPartition(
            @RequestParam(value = "connectionId") String connectionId // 连接编号
            , @RequestParam(value = "sourceType", defaultValue = "SOURCE") String sourceType // 源类型
            , @RequestParam(value = "keyword", required = false) String keyword // 过滤关键字
            , @RequestParam(value = "regex", required = false) String regex // 过滤表达式
            , @RequestParam(value = "skip", required = false, defaultValue = "0") Integer skip // 偏移量，默认：0
            , @RequestParam(value = "limit", required = false, defaultValue = "20") Integer limit // 页大小，默认：20（小于1为不分页）
            , @RequestParam(value = "syncPartitionTableEnable", required = false, defaultValue = "true") Boolean syncPartitionTableEnable
    ) {
        if (objectAccessGuard != null) {
            objectAccessGuard.requireConnectionView(getLoginUser(), connectionId);
        }
        // keyword 和 regex 只能有一个生效或都不生效
        if (null == regex || regex.isEmpty()) {
            if (null != keyword && !keyword.isEmpty()) {
                regex = MongoUtils.replaceLike(keyword);
            } else {
                regex = null;
            }
        }
        return success(metadataInstancesService.pageTables(connectionId, sourceType, regex, skip, limit, syncPartitionTableEnable));
    }

    @DeleteMapping("logic/schema/{taskId}")
    public ResponseMessage<Void> deleteLogicModel(@PathVariable("taskId") String taskId, @RequestParam("nodeId") String nodeId) {
        metadataInstancesService.deleteLogicModel(taskId, nodeId);
        return success();
    }


    /**
     * 判断某张表是否支持数据校验
     *
     * @param connectionId
     * @return
     */
    @GetMapping("tableSupportInspect")
    public ResponseMessage<TableSupportInspectVo> tableSupportInspect(String connectionId, String tableName) {
        return success(metadataInstancesService.tableSupportInspect(connectionId, tableName));
    }

    /**
     * 判断某张表是否支持数据校验
     *
     * @param tablesSupportInspectParam
     * @return
     */
    @PostMapping("tablesSupportInspect")
    public ResponseMessage<List<TableSupportInspectVo>> tablesSupportInspect(@RequestBody TablesSupportInspectParam tablesSupportInspectParam) {
        return success(metadataInstancesService.tablesSupportInspect(tablesSupportInspectParam));
    }

    @GetMapping("metadata")
    public ResponseMessage<Table> getMetadata(@RequestParam("connectionId") String connectionId
            , @RequestParam("metaType") String metaType, @RequestParam("tableName") String tableName) {
        return success(metadataInstancesService.getMetadata(connectionId, metaType, tableName, getLoginUser()));
    }

    @GetMapping("metadata/v2")
    public ResponseMessage<TapTable> getMetadatav2(@RequestParam("connectionId") String connectionId
            , @RequestParam("metaType") String metaType, @RequestParam("tableName") String tableName) {
        return success(metadataInstancesService.getMetadataV2(connectionId, metaType, tableName, getLoginUser()));
    }

    @PostMapping("metadata/v3")
    public ResponseMessage<Map<String, List<TapTableDto>>> getMetadatav3(@RequestBody Map<String, FindMetadataDto> params) {
        return success(metadataInstancesService.getMetadataV3(params, getLoginUser()));
    }

    @GetMapping("tapTables")
    public ResponseMessage<Page<TapTable>> getTapTable(@RequestParam(value = "filter", required = false) String filterJson) {
        Filter filter = parseFilter(filterJson);
        if (filter == null) {
            filter = new Filter();
        }
        return success(metadataInstancesService.getTapTable(filter, getLoginUser()));
    }

    @GetMapping("search")
    public ResponseMessage<List<Map<String, Object>>> search(@RequestParam("type") String type
            , @RequestParam("keyword") String keyword
            , @RequestParam(value = "lastId", required = false) String lastId
            , @RequestParam(value = "pageSize", required = false, defaultValue = "15") Integer pageSize) {
        return success(metadataInstancesService.search(type, keyword, lastId, pageSize, getLoginUser()));
    }

    /**
     * 前端和产品一致同意 多表选择器可以用分页接口，直接用一次性查全部数据的接口（/tables），暂时先废弃吧
     *
     * @param connectionId
     * @param keyword
     * @param lastId
     * @param pageSize
     * @return
     */
    @GetMapping("tableSearch")
    @Operation(summary = "多表选择器-表正则搜索接口")
    @Deprecated
    public ResponseMessage<List<MetaTableVo>> tableSearch(@RequestParam("connectionId") String connectionId
            , @RequestParam("keyword") String keyword
            , @RequestParam(value = "lastId", required = false) String lastId
            , @RequestParam(value = "pageSize", required = false, defaultValue = "100") Integer pageSize) {
        return success(metadataInstancesService.tableSearch(connectionId, keyword, lastId, pageSize, getLoginUser()));
    }

    /**
     * 和分页接口搭配使用， 批量校验表名称是否存在
     *
     * @param connectionId
     * @param names
     * @return
     */
    @GetMapping("checkNames")
    @Operation(summary = "多表选择器-批量检查表名称")
    public ResponseMessage<MetaTableCheckVo> checkTableNames(@RequestParam("connectionId") String connectionId, @RequestParam("names") List<String> names) {
        return success(metadataInstancesService.checkTableNames(connectionId, names, getLoginUser()));
    }


    /**
     * 查询条件
     * {"_id":{"in":["61519f8ed51f7400c71cfdc1","6155699428f0ea0052de4482","61610d7c8ada020054d1226d","61a49db2728c0100ad04c049","61a49f4e728c0100ad04c14c","6131c368a4a5140052ae130e","61a49d67728c0100ad04c018","61a49d6b728c0100ad04c01d","619f3dd47e7bfb737e8c369f","61a590dc728c0100ad055c3a","6151918c562c8a0052ff1f07","6151b142d51f7400c71d2bea","615424a20e5b5800dbcb4dde","6131d317a4a5140052ae1eed"]}}
     *
     * @param filterJson
     * @param request
     * @param response
     * @return
     */
  /*  @PostMapping("download")
    public ResponseMessage download(@RequestParam(value = "filter", required = false) String filterJson, HttpServletRequest request, HttpServletResponse response) throws IOException {
        Where where = parseWhere(filterJson);
        Map jsonObject = (Map) where.get("_id");
        List idList = (List) jsonObject.get("in");

        Query query = Query.query(Criteria.where("id").in(idList));
        // 查询单个文件
        GridFSFindIterable gridFSFiles = gridFsTemplate.findOne(query);

        if (gridFSFiles == null) {
            return failed("");
        }

        gridFSFiles.

                String fileName = gfsfile.getFilename().replace(",", "");
        //处理中文文件名乱码
        if (request.getHeader("User-Agent").toUpperCase().contains("MSIE") ||
                request.getHeader("User-Agent").toUpperCase().contains("TRIDENT")
                || request.getHeader("User-Agent").toUpperCase().contains("EDGE")) {
            fileName = java.net.URLEncoder.encode(fileName, "UTF-8");
        } else {
            //非IE浏览器的处理：
            fileName = new String(fileName.getBytes("UTF-8"), "ISO-8859-1");
        }
        // 通知浏览器进行文件下载
        response.setContentType(gfsfile.getContentType());
        response.setHeader("Content-Disposition", "attachment;filename=\"" + "222.png" + "\"");
        gfsfile.writeTo(response.getOutputStream());
    }*/

    /**
     * @param response a HttpServletResponse
     */

    /**
     * @param response a HttpServletResponse
     */
    @GetMapping(value = "/download")
    public void downloadFile(@RequestParam(value = "type", required = false) String type,
                             @RequestParam(value = "where", required = false) String whereJson,
                             HttpServletResponse response) {
        Where where = parseWhere(whereJson);
        Map jsonObject = (Map) where.get("_id");
        List idList = (List) jsonObject.get("$in");

        Query query = Query.query(Criteria.where("id").in(idList));
        Map<String, Object> data = new HashMap();
        if ("Modules".equals(type)) {
            List<ModulesDto> modulesDtoList = modulesService.findAll(query);

            List<ExportModulesVo> exportModulesVoList = new ArrayList<>();
            data.put("collection", "Modules");
            if (CollectionUtils.isNotEmpty(modulesDtoList)) {
                for (ModulesDto modulesDto : modulesDtoList) {
                    ExportModulesVo exportModulesVo = BeanUtil.copyProperties(modulesDto, ExportModulesVo.class);
                    if (null != modulesDto.getConnection()) {
                        exportModulesVo.setConnection(modulesDto.getConnection().toString());
                    }
                    exportModulesVo.setUser_id(modulesDto.getUserId());
                    if (CollectionUtils.isNotEmpty(exportModulesVo.getFields())) {
                        exportModulesVo.getFields().sort(Comparator.comparing(
                                com.tapdata.tm.commons.schema.Field::getFieldName,
                                Comparator.nullsLast(Comparator.naturalOrder())));
                    }
                    if (CollectionUtils.isNotEmpty(exportModulesVo.getPaths())) {
                        for (Path path : exportModulesVo.getPaths()) {
                            if (CollectionUtils.isNotEmpty(path.getFields())) {
                                path.getFields().sort(Comparator.comparing(
                                        com.tapdata.tm.commons.schema.Field::getFieldName,
                                        Comparator.nullsLast(Comparator.naturalOrder())));
                            }
                        }
                    }
                    exportModulesVoList.add(exportModulesVo);
                }
            }
            data.put("data", exportModulesVoList);
        } else if ("Inspect".equals(type)) {
            List inspectDtoList = inspectService.findAll(query);
            data.put("collection", "Inspect");
            data.put("data", inspectDtoList);
        }

        String downloadContent = JsonUtil.toJsonUseJackson(data);

        String fileName = type + DateUtil.today() + ".gz";
        response.setHeader("Content-Disposition", "attachment; filename=" + fileName);
        ServletOutputStream outputStream = null;
        try {
            outputStream = response.getOutputStream();
            outputStream.write(GZIPUtil.gzip(downloadContent.getBytes(StandardCharsets.UTF_8)));
        } catch (IOException ioe) {
            log.error("下载出错", ioe);
        } finally {
            try {
                response.flushBuffer();
                if (null != outputStream) {
                    outputStream.close();
                }
            } catch (IOException e) {
                log.error("下载关闭流出错", e);
            }
        }
    }

    /**
     * @param request upsert  0跳过已有数据  1 覆盖已有数据
     *                listtags=[{%22id%22:%2261a4c74b728c0100ad04dc07%22,%22value%22:%22category2%22}]&type=APIServer
     * @return
     * @desc 上传元数据
     */
    @PostMapping("/upload")
    public ResponseMessage upload(HttpServletRequest request,
                                  @RequestParam(value = "upsert") String upsert,
                                  @RequestParam(value = "type", required = false) String type,
                                  @RequestParam(value = "listtags", required = false) List<com.tapdata.tm.commons.schema.Tag> listtags) throws IOException {
        MultipartHttpServletRequest multipartRequest = (MultipartHttpServletRequest) request;
        MultipartFile file = multipartRequest.getFile("file");

        if (null == file) {
            log.error("上传文件为空");
            throw new BindException("Upload.File.NotExist");
        }

        byte[] bytes = GZIPUtil.unGzip(file.getBytes());
        String json = new String(bytes);

        if ("Modules".equals(type)) {
            modulesService.importData(json, upsert, listtags, getLoginUser());
        } else if ("Inspect".equals(type)) {
            inspectService.importData(json, upsert, getLoginUser());
        }
        return success();
    }


    @GetMapping("mergerNode/parent/fields")
    public ResponseMessage<List<com.tapdata.tm.commons.schema.Field>> mergeNodeParentField(@RequestParam("taskId") String taskId,
                                                                                           @RequestParam("nodeId") String nodeId) {
        return success(metadataInstancesService.getMergeNodeParentField(taskId, nodeId, getLoginUser()));

    }

    @Operation(summary = "复制任务目标节点字段保存元数据")
    @PostMapping("migrate/saveTable")
    public ResponseMessage<Void> saveMigrateTableInfo(@RequestBody MigrateTableInfoDto dto) {
        metaMigrateService.saveMigrateTableInfo(dto, getLoginUser());
        return success();
    }

    @Operation(summary = "复制任务 重置接口")
    @PostMapping("migrate/reset")
    public ResponseMessage<Void> migrateResetAllTable(@RequestBody MigrateResetTableDto dto) {
        metaMigrateService.migrateResetAllTable(dto, getLoginUser());
        return success();
    }

    @Operation(summary = "类型映射检查")
    @PostMapping("dataType2TapType")
    public ResponseMessage<Map<String, Object>> dataType2TapType(@RequestBody DataType2TapTypeDto dto) {
        Map<String, TapType> res = metadataInstancesService.dataType2TapType(dto, getLoginUser());
        // 转换 TapType 中的 bytes 字段为字符串，防止前端数据失精
        Map<String, Object> convertedRes = convertTapTypeBytesToString(res);
        return success(convertedRes);
    }


    @Operation(summary = "类型映射检查")
    @PostMapping("dataType/checkMultiple")
    public ResponseMessage<DataTypeCheckMultipleVo> dataTypeCheckMultiple(@RequestBody DataTypeCheckMultipleReq req) {
        return success(metadataInstancesService.dataTypeCheckMultiple(req.getDatabaseType(), req.getDataType(), getLoginUser()));
    }


    @Operation(summary = "校验物理表是否存在")
    @GetMapping("check/table/exist")
    public ResponseMessage<Map<String, Boolean>> checkTableExist(@RequestParam("connectionId") String connectionId, @RequestParam("tableName") String tableName) {
        boolean exist = metadataInstancesService.checkTableExist(connectionId, tableName, getLoginUser());
        HashMap<String, Boolean> returnMap = new HashMap<>();
        returnMap.put("exist", exist);
        return success(returnMap);
    }


    @PostMapping("updateTableDesc")
    public ResponseMessage<Void> updateTableDesc(@RequestBody MetadataInstancesDto metadataInstances) {
        metadataInstancesService.updateTableDesc(metadataInstances, getLoginUser());
        return success();
    }

    @PostMapping("updateTableFieldDesc/{id}")
    public ResponseMessage<Void> updateTableFieldDesc(@PathVariable("id")String id,@RequestBody DiscoveryFieldDto discoveryFieldDto) {
        metadataInstancesService.updateTableFieldDesc(id,discoveryFieldDto, getLoginUser());
        return success();
    }


    @PatchMapping("customDesc/table/{qualifiedName}")
    public ResponseMessage<Void> updateTableCustomDesc(@PathVariable("qualifiedName") String qualifiedName
            , @RequestParam("customDesc") String customDesc) {
        metadataInstancesService.updateTableCustomDesc(qualifiedName, customDesc, getLoginUser());
        return success();

    }

    @PatchMapping("customDesc/field/{qualifiedName}")
    public ResponseMessage<Void> updateFieldCustomDesc(@PathVariable("qualifiedName") String qualifiedName
            , @RequestBody Map<String, String> fieldCustomDescMap) {
        metadataInstancesService.updateFieldCustomDesc(qualifiedName, fieldCustomDescMap, getLoginUser());
        return success();

    }

    @Operation(summary = "目标模型支持系数调整的模型展示")
    @PostMapping("multi/transform")
    public ResponseMessage<MetadataInstancesDto> multiTransform(@RequestBody MultiPleTransformReq multiPleTransformReq) {
        UserDetail user = getLoginUser();
        return success(withoutSourceCredentials(metadataInstancesService.multiTransform(multiPleTransformReq, user), user));
    }
    @Operation(summary = "校验缓存键是否有索引")
    @GetMapping("check/filedIndex")
    public ResponseMessage<Boolean> checkMetadataInstancesIndex(@RequestParam("cacheKeys") String cacheKeys,@RequestParam("id") String id){
        return success(metadataInstancesService.checkMetadataInstancesIndex(cacheKeys,id));
    }

    @Operation(summary = "目标模型探测")
    @GetMapping("targetSchemaDetection")
    public ResponseMessage<Void> targetSchemaDetection(@RequestParam("nodeId") String nodeId,@RequestParam("taskId") String taskId) {
        metadataInstancesService.targetSchemaDetection(nodeId,taskId,getLoginUser());
        return success();
    }

    @Operation(summary = "应用配置")
    @PostMapping("saveMetadataInstancesCompareApply")
    public ResponseMessage<Void> saveMetadataInstancesCompareApply(@RequestParam(value = "all") Boolean all,
                                                                                         @RequestParam(value = "nodeId") String nodeId,
                                                                                         @RequestBody(required = false) List<MetadataInstancesApplyParam> metadataInstancesApplyParams) {
        metadataInstancesCompareService.saveMetadataInstancesCompareApply(metadataInstancesApplyParams,getLoginUser(),all,nodeId);
        return success();
    }

    @Operation(summary = "删除配置")
    @DeleteMapping("deleteMetadataInstancesCompareApply")
    public ResponseMessage<Void> deleteMetadataInstancesCompareApply(@RequestParam(value = "all") Boolean all,
                                                                                           @RequestParam(value = "nodeId") String nodeId,
                                                                                           @RequestParam(value = "invalid",required = false) Boolean invalid,
                                                                                           @RequestBody(required = false) List<MetadataInstancesApplyParam> metadataInstancesApplyParams) {
        metadataInstancesCompareService.deleteMetadataInstancesCompareApply(metadataInstancesApplyParams,getLoginUser(),all,invalid,nodeId);
        return success();
    }

    @Operation(summary = "获取目标模型对比结果")
    @GetMapping("getMetadataInstancesCompareResult")
    public ResponseMessage<MetadataInstancesCompareResult> getMetadataInstancesCompareResult(@RequestParam("nodeId") String nodeId,
                                                                                             @RequestParam("taskId") String taskId,
                                                                                             @RequestParam(value = "tableFilter", required = false) String tableFilter,
                                                                                             @RequestParam(value = "page", defaultValue = "1") Integer page, @RequestParam(value = "pageSize", defaultValue = "0") Integer pageSize,
                                                                                             @RequestParam(value = "types", required = false) List<String> types
    )  {
        return success(metadataInstancesCompareService.getMetadataInstancesCompareResult(nodeId,taskId,tableFilter,page,pageSize,types));
    }

    @Operation(summary = "获取目标模型对比统计")
    @GetMapping("compareAndGetMetadataInstancesCompareResult")
    public ResponseMessage<MetadataInstancesCompareResult> compareAndGetMetadataInstancesCompareResult(@RequestParam("nodeId") String nodeId, @RequestParam("taskId") String taskId){
        return success(metadataInstancesCompareService.compareAndGetMetadataInstancesCompareResult(nodeId,taskId,getLoginUser(),true));
    }

    /**
     * 转换 TapType 中的 bytes 字段为字符串，防止前端数据失精
     *
     * @param tapTypeMap 原始的 TapType Map
     * @return 转换后的 Map，bytes 字段为字符串
     */
    public Map<String, Object> convertTapTypeBytesToString(Map<String, TapType> tapTypeMap) {
        if (tapTypeMap == null) {
            return null;
        }

        Map<String, Object> result = new HashMap<>();
        for (Map.Entry<String, TapType> entry : tapTypeMap.entrySet()) {
            String key = entry.getKey();
            TapType tapType = entry.getValue();

            if (tapType == null) {
                result.put(key, null);
                continue;
            }

            // 将 TapType 转换为 Map，然后处理 bytes 字段
            Map<String, Object> tapTypeMap1 = convertTapTypeToMap(tapType);
            result.put(key, tapTypeMap1);
        }

        return result;
    }

    /**
     * 将 TapType 对象转换为 Map，并将 bytes 相关字段转换为字符串
     *
     * @param tapType TapType 对象
     * @return 转换后的 Map
     */
    private Map<String, Object> convertTapTypeToMap(TapType tapType) {
        Map<String, Object> map = new HashMap<>();

        // 基本属性
        map.put("type", tapType.getType());
        map.put("cannotWrite", tapType.getCannotWrite());

        try {
            // 使用反射获取所有字段
            java.lang.reflect.Field[] fields = tapType.getClass().getDeclaredFields();
            for (java.lang.reflect.Field field : fields) {
                field.setAccessible(true);
                String fieldName = field.getName();
                Object value = field.get(tapType);

                // 将 bytes 相关的 Long 字段转换为字符串
                if (value instanceof Long && (fieldName.contains("bytes") || fieldName.contains("Bytes"))) {
                    map.put(fieldName, value.toString());
                } else {
                    map.put(fieldName, value);
                }
            }
        } catch (Exception e) {
            log.warn("Failed to convert TapType to Map using reflection, fallback to basic conversion", e);
            // 如果反射失败，至少保证基本功能
            map.put("tapType", tapType.getClass().getSimpleName());
        }

        return map;
    }

}
