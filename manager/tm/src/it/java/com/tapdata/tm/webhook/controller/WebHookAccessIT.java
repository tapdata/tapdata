package com.tapdata.tm.webhook.controller;

import com.tapdata.tm.Permission.service.PermissionService;
import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.permissions.service.ModuleAccess;
import com.tapdata.tm.webhook.dto.HookOneHistoryDto;
import com.tapdata.tm.webhook.dto.WebHookInfoDto;
import com.tapdata.tm.webhook.params.HistoryPageParam;
import com.tapdata.tm.webhook.server.WebHookHistoryService;
import com.tapdata.tm.webhook.server.WebHookService;
import com.tapdata.tm.webhook.vo.WebHookHistoryInfoVo;
import com.tapdata.tm.webhook.vo.WebHookInfoVo;
import jakarta.servlet.http.HttpServletRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.context.support.GenericApplicationContext;

import java.util.List;
import java.util.Locale;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * L2: real {@link ModuleAccess} + {@link WebHookController} + {@link WebHookHistoryController}
 * access-control wiring in a Spring context; permission, settings and webhook storage are boundaries.
 */
@Timeout(10)
class WebHookAccessIT {
    private static final String PERMISSION = WebHookController.WEBHOOK_PERMISSION;

    private GenericApplicationContext context;
    private PermissionService permissionService;
    private SettingsService settingsService;
    private WebHookService<WebHookInfoVo> webHookService;
    private WebHookHistoryService<WebHookHistoryInfoVo> webHookHistoryService;
    private WebHookController webHookController;
    private WebHookHistoryController webHookHistoryController;
    private HttpServletRequest request;
    private UserDetail subAccount;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        permissionService = mock(PermissionService.class);
        settingsService = mock(SettingsService.class);
        webHookService = mock(WebHookService.class);
        webHookHistoryService = mock(WebHookHistoryService.class);
        request = mock(HttpServletRequest.class);
        subAccount = new UserDetail("sub-user-1", null, "jack", "unused", List.of());

        context = new GenericApplicationContext();
        context.registerBean(ModuleAccess.class, () -> new ModuleAccess(permissionService, settingsService));
        context.registerBean(WebHookController.class, () -> {
            WebHookController c = spy(new WebHookController());
            c.setModuleAccess(context.getBean(ModuleAccess.class));
            c.setWebHookService(webHookService);
            doReturn(subAccount).when(c).getLoginUser();
            return c;
        });
        context.registerBean(WebHookHistoryController.class, () -> {
            WebHookHistoryController c = spy(new WebHookHistoryController());
            c.setModuleAccess(context.getBean(ModuleAccess.class));
            c.setWebHookHistoryService(webHookHistoryService);
            doReturn(subAccount).when(c).getLoginUser();
            return c;
        });
        context.refresh();

        webHookController = context.getBean(WebHookController.class);
        webHookHistoryController = context.getBean(WebHookHistoryController.class);
    }

    @AfterEach
    void tearDown() {
        subAccount.setFreeAuth(false);
        context.close();
    }

    @Test
    @DisplayName("TAP-13364 无 v2_alarm_settings_menu 权限的企业版子账号访问 Webhook 全部端点均被拒绝且不触达服务层")
    void should_reject_unauthorized_sub_account_on_all_webhook_endpoints() {
        when(settingsService.isCloud()).thenReturn(false);
        when(permissionService.checkCurrentUserHasPermission(PERMISSION, "sub-user-1")).thenReturn(false);

        WebHookInfoDto dto = new WebHookInfoDto();
        HookOneHistoryDto historyDto = new HookOneHistoryDto();
        String[] ids = new String[]{"507f1f77bcf86cd799439011"};

        assertUnauthorized(() -> webHookController.currentUserWebHookInfoList(null, request));
        assertUnauthorized(() -> webHookController.create(dto, request));
        assertUnauthorized(() -> webHookController.findWebHookByHookId(ids[0]));
        assertUnauthorized(() -> webHookController.update(dto));
        assertUnauthorized(() -> webHookController.closeOneWebHookByHookId(ids[0]));
        assertUnauthorized(() -> webHookController.closeWebHookByHookIds(ids));
        assertUnauthorized(() -> webHookController.reOpenOne(ids[0]));
        assertUnauthorized(() -> webHookController.reOpenAll(ids));
        assertUnauthorized(() -> webHookController.deleteOneWebHookByHookId(ids[0]));
        assertUnauthorized(() -> webHookController.deleteWebHookByHookIds(ids));
        assertUnauthorized(() -> webHookController.ping(dto));
        assertUnauthorized(() -> webHookHistoryController.currentUserWebHookInfoList(ids[0], 0, 10, request));
        assertUnauthorized(() -> webHookHistoryController.reSend(historyDto));

        // freeAuth 仅标记白名单请求，不能绕过模块权限
        subAccount.setFreeAuth(true);
        assertUnauthorized(() -> webHookController.reOpenOne(ids[0]));
        assertUnauthorized(() -> webHookHistoryController.reSend(historyDto));

        verifyNoInteractions(webHookService, webHookHistoryService);
    }

    @Test
    @DisplayName("TAP-13364 具备 v2_alarm_settings_menu 权限的企业版子账号可正常调用 Webhook 与发送历史全部端点")
    void should_allow_authorized_sub_account_on_all_webhook_endpoints() {
        when(settingsService.isCloud()).thenReturn(false);
        when(permissionService.checkCurrentUserHasPermission(PERMISSION, "sub-user-1")).thenReturn(true);

        String hookId = "507f1f77bcf86cd799439011";
        String[] ids = new String[]{hookId};
        WebHookInfoDto dto = new WebHookInfoDto();
        WebHookInfoVo vo = new WebHookInfoVo();
        HookOneHistoryDto historyDto = new HookOneHistoryDto();
        WebHookHistoryInfoVo historyVo = new WebHookHistoryInfoVo();

        when(webHookService.list(any(), eq(subAccount), any(Locale.class))).thenReturn(new Page<>(1L, List.of(vo)));
        when(webHookService.create(dto, subAccount)).thenReturn(vo);
        when(webHookService.findWebHookByHookId(hookId, subAccount)).thenReturn(vo);
        when(webHookService.update(dto, subAccount)).thenReturn(vo);
        when(webHookService.close(any(String[].class), eq(subAccount))).thenReturn(List.of(vo));
        when(webHookService.reOpen(any(String[].class), eq(subAccount))).thenReturn(List.of(vo));
        when(webHookService.ping(dto, subAccount)).thenReturn(historyDto);
        when(webHookHistoryService.list(any(HistoryPageParam.class), eq(subAccount), any(Locale.class)))
                .thenReturn(new Page<>(1L, List.of(historyVo)));
        when(webHookHistoryService.reSend(historyDto, subAccount)).thenReturn(historyVo);

        assertThat(webHookController.currentUserWebHookInfoList("{}", request).getData().getTotal()).isEqualTo(1L);
        assertThat(webHookController.create(dto, request).getData()).isSameAs(vo);
        assertThat(webHookController.findWebHookByHookId(hookId).getData()).isSameAs(vo);
        assertThat(webHookController.update(dto).getData()).isSameAs(vo);
        assertThat(webHookController.closeOneWebHookByHookId(hookId).getData()).isSameAs(vo);
        assertThat(webHookController.closeWebHookByHookIds(ids).getData()).containsExactly(vo);
        assertThat(webHookController.reOpenOne(hookId).getData()).isSameAs(vo);
        assertThat(webHookController.reOpenAll(ids).getData()).containsExactly(vo);
        webHookController.deleteOneWebHookByHookId(hookId);
        webHookController.deleteWebHookByHookIds(ids);
        assertThat(webHookController.ping(dto).getData()).isSameAs(historyDto);
        assertThat(webHookHistoryController.currentUserWebHookInfoList(hookId, 0, 20, request).getData().getTotal()).isEqualTo(1L);
        assertThat(webHookHistoryController.reSend(historyDto).getData()).isSameAs(historyVo);

        verify(webHookService).list(any(Filter.class), eq(subAccount), any(Locale.class));
        verify(webHookService).update(dto, subAccount);
        verify(webHookHistoryService).reSend(historyDto, subAccount);
    }

    @Test
    @DisplayName("TAP-13364 云版环境延续 ModuleAccess 约定直接放行且不查角色权限")
    void should_allow_cloud_user_without_checking_permission_service() {
        when(settingsService.isCloud()).thenReturn(true);
        WebHookInfoVo vo = new WebHookInfoVo();
        when(webHookService.reOpen(any(String[].class), eq(subAccount))).thenReturn(List.of(vo));

        assertThat(webHookController.reOpenOne("507f1f77bcf86cd799439011").getData()).isSameAs(vo);
        verify(permissionService, never()).checkCurrentUserHasPermission(any(), any());
    }

    private static void assertUnauthorized(Runnable action) {
        assertThatThrownBy(action::run)
                .isInstanceOfSatisfying(BizException.class, e -> assertThat(e.getErrorCode()).isEqualTo("NotAuthorized"));
    }
}
