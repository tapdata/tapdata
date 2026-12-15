package com.tapdata.tm.apiCalls.controller;

import com.tapdata.tm.apiCalls.dto.ApiCallDto;
import com.tapdata.tm.apiCalls.param.GetClientParam;
import com.tapdata.tm.apiCalls.service.ApiCallService;
import com.tapdata.tm.apiCalls.vo.ApiCallDetailVo;
import com.tapdata.tm.apiCalls.vo.ApiPercentile;
import com.tapdata.tm.base.controller.BaseController;
import com.tapdata.tm.base.dto.Field;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.dto.Where;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;


/**
 * @Date: 2021/10/15
 * @Description:
 */
@Tag(name = "ApiCalls", description = "ApiCalls 相关接口")
@RestController
@Slf4j
@RequestMapping(value = {"/api/ApiCalls"})
public class ApiCallController extends BaseController {

    @Autowired
    private ApiCallService apiCallService;
    @Autowired
    private com.tapdata.tm.permissions.service.ObjectAccessGuard objectAccessGuard;


    @Operation(summary = "api 没发送一次调用，都会调用该接口，网apicalls表新增一条记录")
    @PostMapping
    public ResponseMessage save(@RequestBody List<ApiCallDto> saveApiCallParamList) {
        return success(apiCallService.save(saveApiCallParamList, getLoginUser()));
    }

    /**
     * 分页返回
     *
     * @param filterJson
     * @return
     */
    @GetMapping
    public ResponseMessage<Page<ApiCallDetailVo>> find(@RequestParam(value = "filter", required = false) String filterJson) {
        Filter filter = parseFilter(filterJson);
        if (filter == null) {
            filter = new Filter();
        }
        com.tapdata.tm.config.security.UserDetail user = getLoginUser();
        if (user == null) {
            throw new com.tapdata.tm.base.exception.BizException("NotAuthorized");
        }
        if (!user.isRoot()) {
            if (objectAccessGuard == null) {
                throw new com.tapdata.tm.base.exception.BizException("NotAuthorized");
            }
            List<String> visibleModuleIds = objectAccessGuard.findAllVisibleModuleIds(user);
            if (visibleModuleIds.isEmpty()) {
                return success(Page.empty());
            }
            Where where = filter.getWhere();
            if (where == null) {
                where = new Where();
                filter.setWhere(where);
            }
            Object requestedAllPathId = where.get("allPathId");
            if (requestedAllPathId instanceof String s && org.apache.commons.lang3.StringUtils.isNotBlank(s)) {
                if (!visibleModuleIds.contains(s)) {
                    return success(Page.empty());
                }
            } else if (requestedAllPathId instanceof java.util.Map<?, ?> reqMap
                    && reqMap.get("$in") instanceof java.util.Collection<?> reqIds) {
                List<String> allowed = reqIds.stream()
                        .filter(java.util.Objects::nonNull)
                        .map(String::valueOf)
                        .filter(visibleModuleIds::contains)
                        .distinct()
                        .toList();
                if (allowed.isEmpty()) {
                    return success(Page.empty());
                }
                where.put("allPathId", java.util.Map.of("$in", allowed));
            } else {
                where.put("allPathId", java.util.Map.of("$in", visibleModuleIds));
            }
        }
        return success(apiCallService.find(filter));
    }


    /**
     * Patch attributes for a model instance and persist it into the data source
     *
     * @param metadataDefinition
     * @return
     */
    @Operation(summary = "Patch attributes for a model instance and persist it into the data source")
    @PatchMapping
    public ResponseMessage<ApiCallDto> updateById(@RequestBody ApiCallDto metadataDefinition) {
        return success(apiCallService.updateById(metadataDefinition, getLoginUser()));
    }


    /**
     * Find a model instance by {{id}} from the data source
     *
     * @return
     */
    @Operation(summary = "Find a model instance by {{id}} from the data source")
    @GetMapping("{id}")
    public ResponseMessage<ApiCallDetailVo> findById(@PathVariable("id") String id) {
        com.tapdata.tm.config.security.UserDetail user = getLoginUser();
        if (user == null) {
            throw new com.tapdata.tm.base.exception.BizException("NotAuthorized");
        }
        ApiCallDetailVo detail = apiCallService.findById(id, user);
        if (detail != null && !user.isRoot()) {
            if (objectAccessGuard == null) {
                throw new com.tapdata.tm.base.exception.BizException("NotAuthorized");
            }
            if (org.apache.commons.lang3.StringUtils.isNotBlank(detail.getApiId())) {
                objectAccessGuard.requireModuleView(user, detail.getApiId());
            } else if (org.apache.commons.lang3.StringUtils.isNotBlank(detail.getApiPath())) {
                objectAccessGuard.requireApiMonitorView(user, detail.getApiPath());
            } else {
                throw new com.tapdata.tm.base.exception.BizException("NotAuthorized");
            }
        }
        return success(detail);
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
        apiCallService.deleteLogicsById(id);
        return success();
    }


    /**
     * Update instances of the model matched by {{where}} from the data source.
     *
     * @param whereJson
     * @return
     */
    @Operation(summary = "Update instances of the model matched by {{where}} from the data source")
    @PostMapping("update")
    public ResponseMessage<Map<String, Long>> updateByWhere(@RequestParam("where") String whereJson, @RequestBody ApiCallDto metadataDefinition) {
        Where where = parseWhere(whereJson);
        long count = apiCallService.updateByWhere(where, metadataDefinition, getLoginUser());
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
    public ResponseMessage<ApiCallDto> upsertByWhere(@RequestParam("where") String whereJson, @RequestBody ApiCallDto metadataDefinition) {
        Where where = parseWhere(whereJson);
        return success(apiCallService.upsertByWhere(where, metadataDefinition, getLoginUser()));
    }

    @GetMapping("findClients")
    public ResponseMessage getClients(@RequestBody(required = false) GetClientParam getClientParam) {
        List<String> moduleIds = new ArrayList<>();
        if (null != getClientParam && getClientParam.getModuleIdList() != null) {
            moduleIds = getClientParam.getModuleIdList();
        }
        com.tapdata.tm.config.security.UserDetail user = getLoginUser();
        if (user == null) {
            throw new com.tapdata.tm.base.exception.BizException("NotAuthorized");
        }
        if (!user.isRoot()) {
            if (objectAccessGuard == null) {
                throw new com.tapdata.tm.base.exception.BizException("NotAuthorized");
            }
            moduleIds = moduleIds.isEmpty()
                    ? objectAccessGuard.findAllVisibleModuleIds(user)
                    : new ArrayList<>(objectAccessGuard.canViewModuleIds(user, moduleIds));
            if (moduleIds.isEmpty()) {
                return success(new ArrayList<>());
            }
        }
        return success(apiCallService.findClients(moduleIds));
    }


    @GetMapping("getAllMethod")
    public ResponseMessage getAllMethod(@RequestBody(required = false) GetClientParam getClientParam) {
        List<String> allMethod = new ArrayList<>();
        allMethod.add("GET");
        allMethod.add("POST");
        allMethod.add("DELETE");
        allMethod.add("PUT");
        allMethod.add("PATCH");
        return success(allMethod);
    }

    @GetMapping("getAllResponseCode")
    public ResponseMessage getAllResponseCode(@RequestBody(required = false) GetClientParam getClientParam) {
        List<String> allMethod = new ArrayList<>();
        allMethod.add("200");
        allMethod.add(" ");
        return success(allMethod);
    }

    /**
     * @param apiId 必填
     * @param from  开始时间(时间戳) 默认1小时前
     * @param end   结束时间（时间戳）默认当前
     * @return {p50,p95,p99}
     */
    @GetMapping("/percentile/{apiId}")
    public ResponseMessage<ApiPercentile> getAllApiName(@PathVariable(name = "apiId") String apiId,
                                                        @RequestParam(name = "from", required = false) Long from,
                                                        @RequestParam(name = "end", required = false) Long end) {
        com.tapdata.tm.config.security.UserDetail user = getLoginUser();
        if (user == null) {
            throw new com.tapdata.tm.base.exception.BizException("NotAuthorized");
        }
        if (!user.isRoot()) {
            if (objectAccessGuard == null) {
                throw new com.tapdata.tm.base.exception.BizException("NotAuthorized");
            }
            objectAccessGuard.requireModuleView(user, apiId);
        }
        return success(apiCallService.getApiPercentile(apiId, from, end));
    }
}