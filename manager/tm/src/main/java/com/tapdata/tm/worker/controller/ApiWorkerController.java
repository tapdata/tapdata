package com.tapdata.tm.worker.controller;

import com.tapdata.tm.base.annotation.IgnoreLogin;
import com.tapdata.tm.base.controller.BaseController;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.commons.ping.PingDto;
import com.tapdata.tm.commons.ping.PingType;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.permissions.service.ModuleAccess;
import com.tapdata.tm.worker.dto.ApiServerInfo;
import com.tapdata.tm.worker.service.ApiWorkerServer;
import lombok.extern.slf4j.Slf4j;
import org.bson.types.ObjectId;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * @author <a href="2749984520@qq.com">Gavin'Xiao</a>
 * @author <a href="https://github.com/11000100111010101100111">Gavin'Xiao</a>
 * @version v1.0 2025/9/4 10:24 Create
 * @description
 */
@Slf4j
@RestController
@RequestMapping("/api/api-server-worker")
public class ApiWorkerController extends BaseController {
    @Autowired
    private ApiWorkerServer apiWorkerServer;
    @Autowired
    private ModuleAccess moduleAccess;

    /**
     * get worker's info by processId
     * */
    @GetMapping()
    public ResponseMessage<ApiServerInfo> getWorkers(@RequestParam(name = "processId", required = true) String processId) {
        requireReadAccess();
        return success(apiWorkerServer.getWorkers(processId));
    }

    /**
     * get all api-server's info (cup & memory usage)
     * */
    @GetMapping("/cpu-mem")
    public ResponseMessage<List<ApiServerInfo>> getAllWorkers() {
        requireReadAccess();
        return success(apiWorkerServer.getApiServerWorkerInfo());
    }

    @DeleteMapping("/delete")
    public ResponseMessage<Void> delete(@RequestParam(name = "processId", required = true) String processId) {
        requireWriteAccess();
        apiWorkerServer.delete(processId, null);
        return success();
    }

    @DeleteMapping("/delete-worker")
    public ResponseMessage<Void> deleteWorker(@RequestParam(name = "processId", required = true) String processId,
                                           @RequestParam(name = "processId", required = true) String workerOid) {
        requireWriteAccess();
        apiWorkerServer.delete(processId, workerOid);
        return success();
    }

    private void requireReadAccess() {
        if (moduleAccess == null) {
            throw new com.tapdata.tm.base.exception.BizException("NotAuthorized");
        }
        UserDetail user = getLoginUser();
        moduleAccess.requireAny(user,
                DataPermissionEnumsName.V2_DASHBOARD,
                DataPermissionEnumsName.V2_CLUSTER_MANAGEMENT,
                DataPermissionEnumsName.V2_API_MONITOR);
    }

    private void requireWriteAccess() {
        if (moduleAccess == null) {
            throw new com.tapdata.tm.base.exception.BizException("NotAuthorized");
        }
        moduleAccess.require(getLoginUser(), DataPermissionEnumsName.V2_CLUSTER_MANAGEMENT_OPERATION);
    }

    @IgnoreLogin
    @GetMapping("/ping")
    public ResponseMessage<PingDto> ping() {
        PingDto dto = new PingDto();
        dto.setId(new ObjectId());
        dto.setPingId(dto.getId().toHexString());
        dto.setPingType(PingType.API_SERVER_PING);
        dto.setPingResult(PingDto.PingResult.OK);
        return success(dto);
    }
}
