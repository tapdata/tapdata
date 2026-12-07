package com.tapdata.tm.webhook.controller;

import com.tapdata.tm.Permission.service.PermissionService;
import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.base.controller.BaseController;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.utils.WebUtils;
import com.tapdata.tm.webhook.dto.HookOneHistoryDto;
import com.tapdata.tm.webhook.params.HistoryPageParam;
import com.tapdata.tm.webhook.server.WebHookHistoryService;
import com.tapdata.tm.webhook.vo.WebHookHistoryInfoVo;
import io.swagger.v3.oas.annotations.Operation;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import jakarta.servlet.http.HttpServletRequest;
import java.util.Locale;

/**
 * @author gavin'xiao
 * @date 2024/5/10
 */
@RestController
@RequestMapping("/api/webhook/history")
@Setter(onMethod_ = {@Autowired})
@Slf4j
public class WebHookHistoryController extends BaseController {
    WebHookHistoryService<WebHookHistoryInfoVo> webHookHistoryService;
    PermissionService permissionService;
    SettingsService settingsService;

    private UserDetail requireAlarmSettingsAccess() {
        UserDetail user = getLoginUser();
        if (user == null || (!settingsService.isCloud()
                && !Boolean.TRUE.equals(permissionService.checkCurrentUserHasPermission(
                        DataPermissionEnumsName.V2_ALARM_SETTINGS_MENU, user.getUserId())))) {
            throw new BizException("NotAuthorized");
        }
        return user;
    }

    @Operation(summary = "find all web hook send history of current user")
    @GetMapping("list")
    public ResponseMessage<Page<WebHookHistoryInfoVo>> currentUserWebHookInfoList(@RequestParam(value = "hookId") String hookId,
                                                                                  @RequestParam(value = "pageFrom") int pageFrom,
                                                                                  @RequestParam(value = "pageSize") int pageSize,
                                                                                  HttpServletRequest request) {
        UserDetail user = requireAlarmSettingsAccess();
        HistoryPageParam pageParam = new HistoryPageParam();
        if (StringUtils.isBlank(hookId)) {
            throw new BizException("webhook.history.hook.id.error");
        }
        pageParam.setHookId(hookId);
        if (pageFrom < 0) {
            throw new BizException("webhook.history.page.from.error", hookId);
        }
        pageParam.setPageFrom(pageFrom);
        if (pageSize < 1) {
            throw new BizException("webhook.history.page.size.error", pageSize);
        }
        pageParam.setPageSize(pageSize);
        Locale locale = WebUtils.getLocale(request);
        return success(webHookHistoryService.list(pageParam, user, locale));
    }

    @Operation(summary = "Re-send a history message")
    @PostMapping("re-send")
    public ResponseMessage<WebHookHistoryInfoVo> reSend(@RequestBody HookOneHistoryDto historyDto) {
        UserDetail user = requireAlarmSettingsAccess();
        return success(webHookHistoryService.reSend(historyDto, user));
    }
}
