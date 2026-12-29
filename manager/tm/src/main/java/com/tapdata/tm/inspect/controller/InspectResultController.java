package com.tapdata.tm.inspect.controller;

import cn.hutool.core.bean.BeanUtil;
import com.alibaba.fastjson.JSON;
import com.google.common.collect.Lists;
import com.tapdata.tm.base.controller.BaseController;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.inspect.bean.GroupByFilter;
import com.tapdata.tm.inspect.dto.InspectResultDto;
import com.tapdata.tm.inspect.param.SaveInspectResultParam;
import com.tapdata.tm.inspect.param.UpdateInspectResultParam;
import com.tapdata.tm.inspect.service.InspectResultService;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionDataTypeEnums;
import com.tapdata.tm.permissions.constants.DataPermissionMenuEnums;
import com.tapdata.tm.utils.MongoUtils;
import com.tapdata.tm.utils.QueryUtil;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.enums.ParameterIn;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.StringJoiner;


/**
 * @Date: 2021/09/14
 * @Description:
 */
@Tag(name = "InspectResult", description = "数据校验结果相关接口")
@RestController
@RequestMapping("/api/InspectResults")
@Slf4j
@Setter(onMethod_ = {@Autowired})
public class InspectResultController extends BaseController {
    private InspectResultService inspectResultService;
    /**
     *  engine 通过这个接口 保存校验结果，，这时候会把inspect的内容整个传过来，保存到数据库中。
     *  因为校验历史，需要看到每一次校验的内容，所以InspectReuslt 里面还得保存Inspect的具体数据，不能去掉
     * @param inspectResult
     * @return
     */
    @Operation(summary = "Create a new instance of the model and persist it into the data source")
    @PostMapping
    public ResponseMessage<InspectResultDto> save(@RequestBody SaveInspectResultParam inspectResult) {
        log.info("InspectResultController--save。 inspectResult：{} ",  JSON.toJSONString(inspectResult));

        InspectResultDto save = inspectResultService.saveInspectResult(inspectResult, getLoginUser());
        inspectResultService.createAndPatch(save);
        return success(save);
    }

    /**
     *  Patch an existing model instance or insert a new one into the data source
     * @param inspectResult
     * @return
     */
    @Operation(summary = "Patch an existing model instance or insert a new one into the data source")
    @PatchMapping()
    public ResponseMessage<InspectResultDto> update(@RequestBody InspectResultDto inspectResult) {
        log.info("InspectResultController--update。 inspectResult：{} ",  JSON.toJSONString(inspectResult));
        InspectResultDto save = inspectResultService.save(inspectResult, getLoginUser());
        inspectResultService.createAndPatch(save);
        return success(save);
    }

    protected void checkInspect(String inspectId, DataPermissionActionEnums... enums) {
        for (DataPermissionActionEnums action : enums) {
            DataPermissionHelper.check(
                    getLoginUser(),
                    DataPermissionMenuEnums.INSPECT_TACK,
                    action,
                    DataPermissionDataTypeEnums.INSPECT,
                    inspectId,
                    () -> null,
                    () -> {
                        throw new BizException("insufficient.permissions", "", needAction(DataPermissionDataTypeEnums.INSPECT, enums));
                    }
            );
        }
    }
    protected String needAction(DataPermissionDataTypeEnums dataTypeEnums, DataPermissionActionEnums... need) {
        StringJoiner joiner = new StringJoiner(", ");
        for (DataPermissionActionEnums a : need) {
            joiner.add(String.format("%s.%s", dataTypeEnums.getCollection().toLowerCase(), a.name().toLowerCase()));
        }
        return joiner.toString();
    }

    /**
     * 查询校验结果列表
     * @param filterJson
     * @return
     */
    @Operation(summary = "查询校验结果列表")
    @GetMapping
    public ResponseMessage<Page<InspectResultDto>> find(
            @RequestParam(value = "filter", required = false) String filterJson,
            @RequestParam(value = "inspectGroupByFirstCheckId", required = false) Boolean inspectGroupByFirstCheckId) {
        filterJson = replaceLoopBack(filterJson);
        GroupByFilter filter = JsonUtil.parseJson(filterJson, GroupByFilter.class);
        if (filter == null) {
            filter = new GroupByFilter();
        }

        if (inspectGroupByFirstCheckId == null) {
            inspectGroupByFirstCheckId = false;
            if (filter.getInspectGroupByFirstCheckId() != null) {
                inspectGroupByFirstCheckId = filter.getInspectGroupByFirstCheckId();
            }
        }
        Object inspectIdObject = filter.getWhere().get("inspect_id");
        if (inspectIdObject instanceof Map) {
            List<String> idList = filterViewPermissionNotInspectId(filter.getWhere());
            if (idList.isEmpty()) return success(new Page<>(0, Lists.newArrayList()));
            Where w = filter.getWhere();
            applyPermittedInspectIdFilter(w, inspectIdObject, idList);
            filter.setWhere(w);
        } else {
            String inspectId = String.valueOf(inspectIdObject);
            if (null == MongoUtils.toObjectId(inspectId)) {
                InspectResultDto one = inspectResultService.findOne(Query.query(Criteria.where("_id").is(MongoUtils.toObjectId(String.valueOf(filter.getWhere().get("id"))))));
                if (null == one || null == one.getInspect_id()) {
                    throw new BizException("inspect.result.not.exists", filter.getWhere().get("id"));
                }
                inspectId = one.getInspect_id();
            }
            checkInspect(inspectId, DataPermissionActionEnums.View);
        }
        return success(inspectResultService.find(filter, getLoginUser(), inspectGroupByFirstCheckId));
    }

    protected List<String> filterViewPermissionNotInspectId(Where where) {
        if (null == where) return new ArrayList<>();
        Object inspectIdCond = where.get("inspect_id");
        if (null == inspectIdCond) return new ArrayList<>();
        Query query;
        if (inspectIdCond instanceof Map<?, ?> condMap
                && condMap.size() == 1
                && condMap.containsKey("$in")
                && condMap.get("$in") instanceof Collection<?> inValues) {
            if (inValues.isEmpty()) return new ArrayList<>();
            query = Query.query(Criteria.where("inspect_id").in(inValues));
        } else if (inspectIdCond instanceof Map<?, ?>) {
            query = Query.query(QueryUtil.parseWhereToCriteria(Where.where("inspect_id", inspectIdCond)));
        } else {
            query = Query.query(Criteria.where("inspect_id").is(inspectIdCond));
        }
        query.fields().include("inspect_id");
        List<InspectResultDto> dtos = inspectResultService.findAll(query);
        if (null == dtos || dtos.isEmpty()) return new ArrayList<>();
        Set<String> candidateIds = new LinkedHashSet<>();
        for (InspectResultDto dto : dtos) {
            if (null != dto && null != dto.getInspect_id()) {
                candidateIds.add(dto.getInspect_id());
            }
        }
        Set<String> ids = new LinkedHashSet<>();
        for (String inspectId : candidateIds) {
            try {
                //过滤掉没有权限校验任务
                checkInspect(inspectId, DataPermissionActionEnums.View);
                ids.add(inspectId);
            } catch (Exception e) {
                log.warn(e.getMessage());
            }
        }
        return new ArrayList<>(ids);
    }

    private void applyPermittedInspectIdFilter(Where where, Object originalInspectIdCond, List<String> permittedIds) {
        Map<String, Object> permittedIn = new HashMap<>();
        permittedIn.put("$in", permittedIds);
        if (originalInspectIdCond instanceof Map<?, ?> origMap
                && origMap.size() == 1
                && origMap.containsKey("$in")) {
            where.put("inspect_id", permittedIn);
            return;
        }
        List<Object> andConditions = new ArrayList<>();
        Object existingAnd = where.get("$and");
        if (existingAnd instanceof Collection<?> existingList) {
            andConditions.addAll(existingList);
        }
        Map<String, Object> origClause = new HashMap<>();
        origClause.put("inspect_id", originalInspectIdCond);
        Map<String, Object> permittedClause = new HashMap<>();
        permittedClause.put("inspect_id", permittedIn);
        andConditions.add(origClause);
        andConditions.add(permittedClause);
        where.remove("inspect_id");
        where.put("$and", andConditions);
    }


    /**
     *  Replace an existing model instance or insert a new one into the data source
     * @param inspectResult
     * @return
     */
    @Operation(summary = "Replace an existing model instance or insert a new one into the data source")
    @PutMapping
    public ResponseMessage<InspectResultDto> put(@RequestBody InspectResultDto inspectResult) {
        InspectResultDto one = inspectResultService.findOne(Query.query(Criteria.where("_id").is(inspectResult.getId())));
        if (null == one || null == one.getInspect_id()) {
            throw new BizException("inspect.result.not.exists", inspectResult.getId());
        }
        String inspectId = one.getInspect_id();
        checkInspect(inspectId, DataPermissionActionEnums.Edit);
        return success(inspectResultService.replaceOrInsert(inspectResult, getLoginUser()));
    }



    /**
     *  Patch attributes for a model instance and persist it into the data source
     * @param inspectResult
     * @return
     */
    @Operation(summary = "Patch attributes for a model instance and persist it into the data source")
    @PatchMapping("{id}")
    public ResponseMessage<InspectResultDto> updateById(@PathVariable("id") String id, @RequestBody InspectResultDto inspectResult) {
        log.info("InspectResultController--updateById。 inspectResult：{} ",  JSON.toJSONString(inspectResult));
        InspectResultDto one = inspectResultService.findOne(Query.query(Criteria.where("_id").is(id)));
        if (null == one || null == one.getInspect_id()) {
            throw new BizException("inspect.result.not.exists", id);
        }
        String inspectId = one.getInspect_id();
        checkInspect(inspectId, DataPermissionActionEnums.Edit);
        inspectResult.setId(MongoUtils.toObjectId(id));
        return success(inspectResultService.save(inspectResult, getLoginUser()));
    }


    /**
     * 获取校验详情
     * @param filter
     * @return
     */
    @Operation(summary = "获取校验详情")
    @GetMapping("findById")
    public ResponseMessage<InspectResultDto> findById(@RequestParam("filter") String filter) {
        Filter f = parseFilter(filter);
        InspectResultDto one = inspectResultService.findOne(Query.query(Criteria.where("_id").is(f.getWhere().get("id"))));
        if (null == one || null == one.getInspect_id()) {
            throw new BizException("inspect.result.not.exists", f.getWhere().get("id"));
        }
        String inspectId = one.getInspect_id();
        checkInspect(inspectId, DataPermissionActionEnums.View);
        return success(inspectResultService.findById(f, getLoginUser()));
    }

    /**
     * Delete a model instance by {{id}} from the data source
     * @param id
     * @return
     */
    @Operation(summary = "Delete a model instance by {{id}} from the data source")
    @DeleteMapping("{id}")
    public ResponseMessage<Void> delete(@PathVariable("id") String id) {
        InspectResultDto one = inspectResultService.findOne(Query.query(Criteria.where("_id").is(id)));
        if (null == one || null == one.getInspect_id()) {
            throw new BizException("inspect.result.not.exists", id);
        }
        String inspectId = one.getInspect_id();
        checkInspect(inspectId, DataPermissionActionEnums.Delete);
        inspectResultService.deleteById(MongoUtils.toObjectId(id), getLoginUser());
        return success();
    }

    /**
     *  Find first instance of the model matched by filter from the data source.
     * @param filterJson
     * @return
     */
    @Operation(summary = "Find first instance of the model matched by filter from the data source.")
    @GetMapping("findOne")
    public ResponseMessage<InspectResultDto> findOne(
            @Parameter(in = ParameterIn.QUERY,
                    description = "Filter defining fields, where, sort, skip, and limit - must be a JSON-encoded string (`{\"where\":{\"something\":\"value\"},\"field\":{\"something\":true|false},\"sort\": [\"name desc\"],\"page\":1,\"size\":20}`)."
            )
            @RequestParam(value = "filter", required = false) String filterJson) {
        log.info("InspectResultController--findOne。 filterJson：{} ",  filterJson);
        Filter filter = parseFilter(filterJson);
        if (filter == null) {
            filter = new Filter();
        }
        Where where = filter.getWhere();
        if (where == null) {
            where = new Where();
            filter.setWhere(where);
        }
        Object id = where.get("id");
        if (null != id) {
            InspectResultDto one = inspectResultService.findOne(Query.query(Criteria.where("_id").is(id)));
            if (null == one || null == one.getInspect_id()) {
                throw new BizException("inspect.result.not.exists", id);
            }
            checkInspect(one.getInspect_id(), DataPermissionActionEnums.View);
            return success(inspectResultService.findOne(filter, getLoginUser()));
        }
        Object inspectIdObject = where.get("inspect_id");
        if (inspectIdObject instanceof Map) {
            List<String> idList = filterViewPermissionNotInspectId(where);
            if (idList.isEmpty()) return success(null);
            applyPermittedInspectIdFilter(where, inspectIdObject, idList);
            return success(inspectResultService.findOne(filter, getLoginUser()));
        }
        if (null != inspectIdObject) {
            checkInspect(String.valueOf(inspectIdObject), DataPermissionActionEnums.View);
            return success(inspectResultService.findOne(filter, getLoginUser()));
        }
        InspectResultDto target = inspectResultService.findOne(filter, getLoginUser());
        if (null == target) {
            return success(null);
        }
        if (null == target.getInspect_id()) {
            throw new BizException("insufficient.permissions", "", needAction(DataPermissionDataTypeEnums.INSPECT, DataPermissionActionEnums.View));
        }
        checkInspect(target.getInspect_id(), DataPermissionActionEnums.View);
        return success(target);
    }

    /**
     *  Update instances of the model matched by {{where}} from the data source.
     * @param whereJson
     * @return
     */
    @Operation(summary = "Update instances of the model matched by {{where}} from the data source")
    @PostMapping("update")
    public ResponseMessage<Map<String, Long>> updateByWhere(@RequestParam("where") String whereJson, @RequestBody UpdateInspectResultParam updateInspectResultParam) {
        log.info("InspectResultController--updateByWhere 。whereJson：{}， InspectDto：{} ", whereJson, JSON.toJSONString(updateInspectResultParam));
        Where where = parseWhere(whereJson);
        if (null == where) {
            where = new Where();
        }
        List<InspectResultDto> targets = inspectResultService.findAll(where, getLoginUser());
        HashMap<String, Long> countValue = new HashMap<>();
        if (null == targets || targets.isEmpty()) {
            countValue.put("count", 0L);
            return success(countValue);
        }
        List<org.bson.types.ObjectId> authorizedResultIds = new ArrayList<>();
        Set<String> targetInspectIds = new LinkedHashSet<>();
        for (InspectResultDto target : targets) {
            if (null == target) continue;
            if (null == target.getInspect_id()) {
                throw new BizException("insufficient.permissions", "", needAction(DataPermissionDataTypeEnums.INSPECT, DataPermissionActionEnums.Edit));
            }
            if (null != target.getId()) {
                authorizedResultIds.add(target.getId());
            }
            targetInspectIds.add(target.getInspect_id());
        }
        for (String targetInspectId : targetInspectIds) {
            checkInspect(targetInspectId, DataPermissionActionEnums.Edit);
        }
        InspectResultDto inspectResultDto = BeanUtil.copyProperties(updateInspectResultParam, InspectResultDto.class);
        String bodyInspectId = inspectResultDto.getInspect_id();
        if (null != bodyInspectId && !bodyInspectId.isEmpty() && !targetInspectIds.contains(bodyInspectId)) {
            checkInspect(bodyInspectId, DataPermissionActionEnums.Edit);
        }
        Where authorizedWhere = buildAuthorizedUpdateWhere(where, authorizedResultIds, new ArrayList<>(targetInspectIds));
        long count = inspectResultService.updateByWhere(authorizedWhere, inspectResultDto, getLoginUser());
        countValue.put("count", count);
        return success(countValue);
    }

    private Where buildAuthorizedUpdateWhere(Where originalWhere, List<org.bson.types.ObjectId> authorizedIds, List<String> authorizedInspectIds) {
        List<Object> andConditions = new ArrayList<>();
        if (originalWhere != null && !originalWhere.isEmpty()) {
            andConditions.add(new HashMap<>(originalWhere));
        }
        if (!authorizedIds.isEmpty()) {
            Map<String, Object> idIn = new HashMap<>();
            idIn.put("$in", authorizedIds);
            Map<String, Object> idClause = new HashMap<>();
            idClause.put("_id", idIn);
            andConditions.add(idClause);
        }
        Map<String, Object> inspectIdIn = new HashMap<>();
        inspectIdIn.put("$in", authorizedInspectIds);
        Map<String, Object> inspectIdClause = new HashMap<>();
        inspectIdClause.put("inspect_id", inspectIdIn);
        andConditions.add(inspectIdClause);
        Where scoped = new Where();
        scoped.put("$and", andConditions);
        return scoped;
    }


    /**
     * engine 更新inspectResult 用
     * @param whereJson
     * @return
     */
    @Operation(summary = "engine 更新inspectResult 用")
    @PostMapping("upsertWithWhere")
    public ResponseMessage<InspectResultDto> upsertByWhere(@RequestParam("where") String whereJson,
                                                           @RequestBody SaveInspectResultParam saveInspectResultParam) {
        log.info("InspectResultController--upsertWithWhere 。whereJson：{}， inspectResult：{} ", whereJson, JSON.toJSONString(saveInspectResultParam));
        whereJson = whereJson.replace("\"_id\"", "\"id\"");
        Where where = parseWhere(whereJson);
        return success(inspectResultService.upsertInspectResultByWhere(where, saveInspectResultParam, getLoginUser()));
    }

}
