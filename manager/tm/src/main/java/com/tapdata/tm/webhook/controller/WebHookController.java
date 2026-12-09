package com.tapdata.tm.webhook.controller;

import com.tapdata.tm.audit.Audited;

import com.tapdata.tm.audit.AuditAction;

import com.tapdata.tm.base.controller.BaseController;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.permissions.service.ModuleAccess;
import com.tapdata.tm.utils.MessageUtil;
import com.tapdata.tm.utils.WebUtils;
import com.tapdata.tm.webhook.dto.HookOneHistoryDto;
import com.tapdata.tm.webhook.dto.WebHookInfoDto;
import com.tapdata.tm.webhook.server.WebHookService;
import com.tapdata.tm.webhook.vo.WebHookInfoVo;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.enums.ParameterIn;
import jakarta.servlet.http.HttpServletRequest;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;


import java.util.List;
import java.util.Locale;

/**
 * @author gavin'xiao
 * @date 2024/5/10
 */
@RestController
@RequestMapping("/api/webhook")
@Setter(onMethod_ = {@Autowired})
@Slf4j
public class WebHookController extends BaseController {
    static final String WEBHOOK_PERMISSION = "v2_alarm_settings_menu";

    WebHookService<WebHookInfoVo> webHookService;
    ModuleAccess moduleAccess;

    private UserDetail requireWebhookAccess() {
        UserDetail user = getLoginUser();
        moduleAccess.require(user, WEBHOOK_PERMISSION);
        return user;
    }

    @Operation(summary = "find all web hook info of current user")
    @GetMapping("list")
    public ResponseMessage<Page<WebHookInfoVo>> currentUserWebHookInfoList(@Parameter(in = ParameterIn.QUERY,
            description = "Filter defining fields, where, sort, skip, and limit - must be a JSON-encoded string (`{\"where\":{\"something\":\"value\"},\"fields\":{\"something\":true|false},\"sort\": [\"name desc\"],\"page\":1,\"size\":20}`)."
    )
                                                                           @RequestParam(value = "filter", required = false) String filterJson,
                                                                           HttpServletRequest request) {
        UserDetail user = requireWebhookAccess();
        Locale locale = WebUtils.getLocale(request);
        return success(webHookService.list(parseFilter(filterJson), user, locale));
    }

    @Operation(summary = "create a web hook info")
    @PostMapping("create")
    @Audited(value = AuditAction.WEBHOOK_CREATE, objectId = "#result?.id", objectName = "#dto.hookName")
    public ResponseMessage<WebHookInfoVo> create(@RequestBody WebHookInfoDto dto, HttpServletRequest request) {
        UserDetail user = requireWebhookAccess();
        Locale locale = WebUtils.getLocale(request);
        dto.setLocale(locale);
        return success(webHookService.create(dto, user));
    }

    @Operation(summary = "find web hook info by hook id")
    @GetMapping("{id}")
    public ResponseMessage<WebHookInfoVo> findWebHookByHookId(@PathVariable(value = "id") String hookId) {
        return success(webHookService.findWebHookByHookId(hookId, requireWebhookAccess()));
    }

    @Operation(summary = "update web hook info")
    @PostMapping("update")
    @Audited(value = AuditAction.WEBHOOK_UPDATE, objectId = "#dto.id", objectName = "#dto.hookName")
    public ResponseMessage<WebHookInfoVo> update(@RequestBody WebHookInfoDto dto) {
        return success(webHookService.update(dto, requireWebhookAccess()));
    }


    @Operation(summary = "close one web hook info by hook id")
    @PostMapping("closeOne/{id}")
    @Audited(value = AuditAction.WEBHOOK_DISABLE, objectId = "#hookId")
    public ResponseMessage<WebHookInfoVo> closeOneWebHookByHookId(@PathVariable(value = "id") String hookId) {
        List<WebHookInfoVo> closed = webHookService.close(new String[]{hookId}, requireWebhookAccess());
        if (closed.isEmpty()) {
            return success(null);
        }
        return success(closed.get(0));
    }

    @Operation(summary = "close many web hook info by hook ids")
    @PostMapping("close")
    @Audited(value = AuditAction.WEBHOOK_DISABLE, objectId = "#ids")
    public ResponseMessage<List<WebHookInfoVo>> closeWebHookByHookIds(@RequestParam(value = "ids") String[] ids) {
        return success(webHookService.close(ids, requireWebhookAccess()));
    }


    @Operation(summary = "Re-Open one web hook info by hook id")
    @PostMapping("re-open-one/{id}")
    @Audited(value = AuditAction.WEBHOOK_ENABLE, objectId = "#hookId")
    public ResponseMessage<WebHookInfoVo> reOpenOne(@PathVariable(value = "id") String hookId) {
        List<WebHookInfoVo> closed = webHookService.reOpen(new String[]{hookId}, requireWebhookAccess());
        if (closed.isEmpty()) {
            return failed("webhook.reOpen.failed");
        }
        return success(closed.get(0));
    }

    @Operation(summary = "Re-Open many web hook info by hook ids")
    @PostMapping("re-open")
    @Audited(value = AuditAction.WEBHOOK_ENABLE, objectId = "#ids")
    public ResponseMessage<List<WebHookInfoVo>> reOpenAll(@RequestParam(value = "ids") String[] ids) {
        return success(webHookService.reOpen(ids, requireWebhookAccess()));
    }


    @Operation(summary = "delete one web hook info by hook id")
    @DeleteMapping("deleteOne/{id}")
    @Audited(value = AuditAction.WEBHOOK_DELETE, objectId = "#hookId")
    public ResponseMessage<Void> deleteOneWebHookByHookId(@PathVariable(value = "id") String hookId) {
        webHookService.delete(new String[]{hookId}, requireWebhookAccess());
        return success();
    }

    @Operation(summary = "delete many web hook info by hook ids")
    @DeleteMapping("delete")
    @Audited(value = AuditAction.WEBHOOK_DELETE, objectId = "#ids")
    public ResponseMessage<Void> deleteWebHookByHookIds(@RequestParam(value = "ids") String[] ids) {
        webHookService.delete(ids, requireWebhookAccess());
        return success();
    }

    @Operation(summary = "ping test")
    @PostMapping("ping")
    @Audited(value = AuditAction.WEBHOOK_TEST, objectName = "#webHookEvent.hookName")
    public ResponseMessage<HookOneHistoryDto> ping(@RequestBody WebHookInfoDto webHookEvent) {
        ResponseMessage<HookOneHistoryDto> success = success(webHookService.ping(webHookEvent, requireWebhookAccess()));
        success.setMessage(MessageUtil.getMessage("webhook.ping.succeed"));
        return success;
    }
}
