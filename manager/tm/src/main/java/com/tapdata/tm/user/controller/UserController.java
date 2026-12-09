package com.tapdata.tm.user.controller;

import com.tapdata.tm.audit.Audited;

import com.tapdata.tm.audit.AuditAction;

import com.tapdata.tm.audit.AuditSource;
import com.tapdata.tm.audit.LoginAuditRecorder;

import cn.hutool.crypto.digest.BCrypt;
import com.mongodb.BasicDBObject;
import com.tapdata.tm.Permission.dto.PermissionDto;
import com.tapdata.tm.Permission.service.PermissionService;
import com.tapdata.tm.Settings.dto.TestResponseDto;
import com.tapdata.tm.accessToken.dto.AccessTokenDto;
import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.accessToken.service.AccessTokenService;
import com.tapdata.tm.base.annotation.IgnoreLogin;
import com.tapdata.tm.base.controller.BaseController;
import com.tapdata.tm.base.dto.*;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.base.security.AccessTokenResolution;
import com.tapdata.tm.base.security.AccessTokenResolver;
import com.tapdata.tm.base.security.UrlTokenMode;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.metadatadefinition.param.BatchUpdateParam;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionDataTypeEnums;
import com.tapdata.tm.permissions.constants.DataPermissionMenuEnums;
import com.tapdata.tm.role.dto.RoleDto;
import com.tapdata.tm.role.service.RoleService;
import com.tapdata.tm.roleMapping.dto.RoleMappingDto;
import com.tapdata.tm.roleMapping.service.RoleMappingService;
import com.tapdata.tm.user.dto.*;
import com.tapdata.tm.user.entity.User;
import com.tapdata.tm.user.param.ResetPasswordParam;
import com.tapdata.tm.alarm.service.AlarmService;
import com.tapdata.tm.commons.task.dto.alarm.AlarmImpactView;
import com.tapdata.tm.user.service.UserService;
import com.tapdata.tm.user.dto.TestLdapDto;
import com.tapdata.tm.userLog.constant.Modular;
import com.tapdata.tm.userLog.service.UserLogService;
import com.tapdata.tm.utils.Lists;
import com.tapdata.tm.utils.RC4Util;
import com.tapdata.tm.utils.SendStatus;
import com.tapdata.tm.utils.WebUtils;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.enums.ParameterIn;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import io.tapdata.utils.AppType;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.bson.types.ObjectId;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cache.caffeine.CaffeineCacheManager;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.http.MediaType;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.io.UnsupportedEncodingException;
import java.net.URLDecoder;
import java.util.*;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static com.tapdata.tm.utils.MongoUtils.toObjectId;

/**
 * @author lg<lirufei0808 @ gmail.com>
 * @date 2020/9/11 6:54 上午
 * @description
 */
@RequiredArgsConstructor
@RestController
@RequestMapping("/api/users")
@Slf4j
@Tag(name = "User", description = "用户信息接口")
@ApiResponses(value = {@ApiResponse(description = "successful operation", responseCode = "200")})
public class UserController extends BaseController {

    @Autowired
    UserService userService;

    @Autowired
    AccessTokenService accessTokenService;

    @Autowired
    PermissionService permissionService;

    @Autowired
    RoleMappingService roleMappingService;

    @Autowired
    private RoleService roleService;

    @Autowired
    UserLogService userLogService;

    @Autowired
    LoginAuditRecorder loginAuditRecorder;

    @Autowired
    private AlarmService alarmService;

    @Autowired
    @Qualifier("caffeineCache")
    private CaffeineCacheManager userCache;

    @Value("${security.auth.url-token-mode:COMPAT}")
    private String urlTokenModeValue = "COMPAT";

    private static final String RC4_KEY = "Gotapd8";

    /**
     * 获取用户信息
     *
     * @return
     */
    /**
     * 显示或复制当前用户的访问码。页面显示与复制通过该接口取得访问码，以便服务端记录这一敏感读取（需求 8.3）。
     */
    @Operation(summary = "Reveal current user's access code")
    @PostMapping("/access-code/reveal")
    @Audited(value = AuditAction.USER_VIEW_ACCESS_CODE,
            objectId = "#root.getLoginUser()?.userId", objectName = "#root.getLoginUser()?.username")
    public ResponseMessage<String> revealAccessCode() {
        UserDto userDto = userService.findById(toObjectId(getLoginUser().getUserId()));
        return sensitiveSuccess(userDto == null ? null : userDto.getAccessCode());
    }

    @Operation(summary = "Reveal a user's access code")
    @PostMapping("/{userId}/access-code/reveal")
    @Audited(value = AuditAction.USER_VIEW_ACCESS_CODE, objectId = "#userId")
    public ResponseMessage<String> revealUserAccessCode(@PathVariable("userId") String userId) {
        UserDetail user = getLoginUser();
        return sensitiveSuccess(dataPermissionCheckOfId(user, userId, DataPermissionActionEnums.View, () -> {
            UserDto target = userService.findById(toObjectId(userId));
            return target == null ? null : target.getAccessCode();
        }));
    }

    @GetMapping("/self")
    public ResponseMessage<UserDto> self() {
        /*UserInfoVo userInfoVo = userService.self(getLoginUser());
        return success(userInfoVo);*/

        UserDto userDto = userService.findById(toObjectId(getLoginUser().getUserId()));
        return success(userDto);
    }

    /**
     * 更新用户信息
     *
     * @return
     */
    @PatchMapping("{id}")
    @Audited(value = AuditAction.USER_UPDATE, action = "T(com.tapdata.tm.audit.AuditSpel).userUpdateAction(#id, #settingJson)", objectId = "#id")
    public ResponseMessage<UserDto> updateUserInfo(@PathVariable("id") String id,
                                                   @RequestBody String settingJson) {
        ServletRequestAttributes attributes = (ServletRequestAttributes) RequestContextHolder.currentRequestAttributes();
        HttpServletRequest request = attributes.getRequest();
        Locale locale = WebUtils.getLocale(request);
        UserDetail userDetail = getLoginUser();
        return dataPermissionCheckOfId(userDetail, id, DataPermissionActionEnums.Edit,
                () -> success(userService.updateUserSetting(id, settingJson, userDetail, locale, true)));
    }

    /**
     * 生成用户token
     *
     * @return
     */
    @PostMapping("generatetoken")
    @IgnoreLogin
    public ResponseMessage<AccessTokenDto> generateToken(@RequestBody GenerateAccessTokenDto accessCodeDto) {
        String accessCode = accessCodeDto.getAccesscode();
        if (StringUtils.isEmpty(accessCode)) {
            loginAuditRecorder.failed(null, LoginAuditRecorder.METHOD_ACCESS_CODE, "AccessCode.Is.Null", AuditSource.OPENAPI);
            return failed("AccessCode.Is.Null");
        }
        AccessTokenDto generateToken = accessTokenService.generateToken(accessCodeDto);
        if (null == generateToken) {
            loginAuditRecorder.failed(null, LoginAuditRecorder.METHOD_ACCESS_CODE, "AccessCode.No.User", AuditSource.OPENAPI);
            return failed("AccessCode.No.User");
        } else {
            loginAuditRecorder.succeeded(generateToken.getUserId(), LoginAuditRecorder.METHOD_ACCESS_CODE, AuditSource.OPENAPI);
            return success(generateToken);
        }
    }

    /**
     * tapdataegine
     * 用这个方法获取token
     *
     * @param request
     * @return
     * @throws IOException
     */
    @RequestMapping(value = "generatetoken",
            method = RequestMethod.POST,
            consumes = MediaType.APPLICATION_FORM_URLENCODED_VALUE)
    @ResponseBody
    @IgnoreLogin
    public ResponseMessage<AccessTokenDto> generatetoken(HttpServletRequest request) throws IOException {
        String accessCode = request.getReader().lines().collect(Collectors.joining(System.lineSeparator()));
        //传过来的的  accesscode形式位： accesscode=3324cfdf-7d3e-4792-bd32-571638d4562f
        accessCode = accessCode.replace("accesscode=", "");

        if (StringUtils.isEmpty(accessCode)) {
            loginAuditRecorder.failed(null, LoginAuditRecorder.METHOD_ACCESS_CODE, "AccessCode.Is.Null", AuditSource.OPENAPI);
            return failed("AccessCode.Is.Null");
        }
        AccessTokenDto generateToken = accessTokenService.generateToken(accessCode);
        if (null == generateToken) {
            loginAuditRecorder.failed(null, LoginAuditRecorder.METHOD_ACCESS_CODE, "AccessCode.No.User", AuditSource.OPENAPI);
            return failed("AccessCode.No.User");
        } else {
            // 表单版与 JSON 版是同一动作，成功分支同样记录，否则该入口的认证事件缺失（TAP-13018 F-13）
            loginAuditRecorder.succeeded(generateToken.getUserId(), LoginAuditRecorder.METHOD_ACCESS_CODE, AuditSource.OPENAPI);
            return success(generateToken);
        }
    }


    @GetMapping("byToken")
    public ResponseMessage<UserDto> getUserByToken() {
        UserDetail user = getLoginUser();
        return getUser(user.getUserId());
    }


    /**
     * 根据userID 查询用户信息
     *
     * @return
     */
    @GetMapping("{userId}")
    public ResponseMessage<UserDto> getUser(@PathVariable(value = "userId") String userId) {
        if (AppType.currentType().isDfs()) {
            return success(Optional.ofNullable(userCache.getCache("userCache"))
                    .map(cache -> cache.get(userId, () -> userService.getUserDetail(userId)))
                    .orElseGet(() -> userService.getUserDetail(userId)));
        }
        return success(userService.getUserDetail(userId));
    }



    /**
     * 根据userID 查询用户权限
     *
     * @return
     */
    @GetMapping("{userId}/permissions")
    public ResponseMessage<Map<String, List>> permissions(@PathVariable(value = "userId") String userId) {

        List<PermissionDto> permissionDtoList = permissionService.getCurrentPermission(userId);
        return success(new HashMap<String, List>() {{
            put("permissions", permissionDtoList);
        }});
    }

    /**
     * Find all instances of the model matched by filter from the data source
     *
     * @param filterJson
     * @return
     */
    @Operation(summary = "Find all instances of the model matched by filter from the data source")
    @GetMapping
    public ResponseMessage<Page<UserDto>> find(
            @Parameter(in = ParameterIn.QUERY,
                    description = "Filter defining fields, where, sort, skip, and limit - must be a JSON-encoded string (`{\"where\":{\"something\":\"value\"},\"fields\":{\"something\":true|false},\"sort\": [\"name desc\"],\"page\":1,\"size\":20}`)."
            )
            @RequestParam(value = "filter", required = false) String filterJson) {
        Filter filter = parseFilter(filterJson);
        if (filter == null) {
            filter = new Filter();
        }
        //用逻辑删除
        Where where=filter.getWhere();
        Map notDeleteMap = new HashMap();
        notDeleteMap.put("$ne", true);
        where.put("isDeleted", notDeleteMap);
        UserDetail userDetail = getLoginUser();
        Filter userFilter = filter;
        Page<UserDto> userDtoPage = DataPermissionMenuEnums.UserManagement.checkAndSetFilter(
                userDetail, DataPermissionActionEnums.View, () -> userService.find(userFilter, userDetail));
        List<UserDto> items = userDtoPage.getItems();
        if (CollectionUtils.isNotEmpty(items)) {
            List<String> ids = items.stream().map(userDto -> userDto.getId().toHexString()).collect(Collectors.toList());
            List<RoleMappingDto> roleMappingDtos = roleMappingService.findAll(Query.query(Criteria.where("principalId").in(ids)));
            if (CollectionUtils.isNotEmpty(roleMappingDtos)) {
                List<ObjectId> objectIds = roleMappingDtos.stream().map(RoleMappingDto::getRoleId).collect(Collectors.toList());
                List<RoleDto> roleDtos = roleService.findAll(Query.query(Criteria.where("_id").in(objectIds)));
                if (CollectionUtils.isNotEmpty(roleDtos)) {
                    roleMappingDtos.forEach(roleMappingDto -> roleDtos.stream()
                            .filter(roleDto -> roleDto.getId().toHexString().equals(roleMappingDto.getRoleId().toHexString()))
                            .findFirst().ifPresent(roleMappingDto::setRole));
                }
                items.forEach(userDto -> {
                    if (userDto.getRoleMappings() == null) {
                        userDto.setRoleMappings(new ArrayList<>());
                    }
                    roleMappingDtos.stream()
                            .filter(roleMappingDto -> roleMappingDto.getPrincipalId().equals(userDto.getId().toHexString()))
                            .forEach(roleMappingDto -> userDto.getRoleMappings().add(roleMappingDto));
                });
            }
        }
        return success(userDtoPage);
    }

    /**
     * Find first instance of the model matched by filter from the data source.
     *
     * @param filterJson
     * @return
     */
    @Operation(summary = "Find first instance of the model matched by filter from the data source.")
    @GetMapping("/findOne")
    public ResponseMessage<UserDto> findOne(
            @Parameter(in = ParameterIn.QUERY,
                    description = "Filter defining fields, where, sort, skip, and limit - must be a JSON-encoded string (`{\"where\":{\"something\":\"value\"},\"field\":{\"something\":true|false},\"sort\": [\"name desc\"],\"page\":1,\"size\":20}`)."
            )
            @RequestParam(value = "filter", required = false) String filterJson) {
        Filter filter = parseFilter(filterJson);
        if (filter == null) {
            filter = new Filter();
        }
        UserDetail userDetail = getLoginUser();
        Filter userFilter = filter;
        return DataPermissionMenuEnums.UserManagement.checkAndSetFilter(
                userDetail, DataPermissionActionEnums.View, () -> success(userService.findOne(userFilter, userDetail)));
    }


    /**
     * 根据邮箱和密码登录
     * 密码需要先进行RC4解密，解密后经过sha256加密后与数据库用户密码匹配
     **/
    @Operation(summary = "user login")
    @PostMapping("/login")
    @IgnoreLogin
    public ResponseMessage<AccessTokenDto> login(@RequestBody @Validated LoginRequest loginRequest) {
        String attemptedAccount = loginRequest.getEmail();
        String method = !"admin@admin.com".equals(attemptedAccount) && userService.checkLdapLoginEnable()
                ? LoginAuditRecorder.METHOD_LDAP : LoginAuditRecorder.METHOD_LOCAL;
        ResponseMessage<AccessTokenDto> result;
        try {
            result = doLogin(loginRequest);
        } catch (BizException e) {
            loginAuditRecorder.failed(attemptedAccount, method, e.getErrorCode(), AuditSource.UI);
            throw e;
        } catch (RuntimeException e) {
            loginAuditRecorder.failed(attemptedAccount, method, "SystemError", AuditSource.UI);
            throw e;
        }
        if (!ResponseMessage.OK.equals(result.getCode())) {
            loginAuditRecorder.failed(attemptedAccount, method, result.getCode(), AuditSource.UI);
        } else if (result.getData() != null) {
            loginAuditRecorder.succeeded(result.getData().getUserId(), attemptedAccount, method, AuditSource.UI);
        }
        return result;
    }

    private ResponseMessage<AccessTokenDto> doLogin(LoginRequest loginRequest) {
        String password;
        try {
            password = RC4Util.decrypt(RC4_KEY, loginRequest.getPassword());
        } catch (Exception e) {
            return failed(e);
        }
        User user;
        // 从setting中获取是否开启AD
        boolean adLoginEnable = userService.checkLdapLoginEnable();
        //若开启，走AD校验，校验通过创建用户，未通过登录失败
        if (adLoginEnable && !"admin@admin.com".equals(loginRequest.getEmail())) {
            boolean login = userService.loginByLdap(loginRequest.getEmail(), password);
            if (!login) {
                throw new BizException(userService.checkLoginBriefTipsEnable("Incorrect.Password"));
            }
            //登录成功查询用户是否存在没有就创建用户
            if (StringUtils.isNotBlank(loginRequest.getEmail())) {
                String[] split = loginRequest.getEmail().split("@");
                if (split != null && split.length > 1) {
                    loginRequest.setEmail(split[0]);
                }
            }
            UserDto adUser = userService.findOne(new Query(Criteria.where("ldapAccount").regex(loginRequest.getEmail(), "i").and("source").is("createLdap")
                    .orOperator(Criteria.where("isDeleted").is(false), Criteria.where("isDeleted").exists(false))));
            if (null == adUser) {
                CreateUserRequest request = new CreateUserRequest();
                request.setLdapAccount(loginRequest.getEmail());
                request.setUsername(loginRequest.getEmail());
                request.setAccesscode("");
                request.setAccountStatus(1);
                request.setPassword(password);
                request.setSource("createLdap");
                request.setEmailVerified(true);
                List<Object> roleusers = new ArrayList<>();
                roleusers.add("5d31ae1ab953565ded04badd");
                request.setRoleusers(roleusers);
                UserDetail userDetail = userService.loadUserByUsername("admin@admin.com");
                adUser = userService.save(request, userDetail);
            }
            user = userService.convertToEntity(User.class, adUser);
            user.setPassword(BCrypt.hashpw(password));
        } else {
            //未开启走原来的逻辑
            user = userService.findOneByEmail(loginRequest.getEmail());
        }
        if (user.getAccountStatus() == 2) {
            return failed("110500", user.isEmailVerified() ? "WAITING_APPROVE" : "EMAIL_NON_VERIFLED");
        } else if (user.getAccountStatus() == 0) {
            return failed("Account.disabled");
        }
        boolean timesOverFive = user.getLoginTimes() != null && user.getLoginTimes() >= 5;
        boolean timeInTenMin = user.getLoginTime() != null
                && user.getLoginTime().getTime() + 1000 * 60 * 10 > System.currentTimeMillis();
        if (timesOverFive && timeInTenMin) {
            throw new BizException("Too.Many.Login.Failures");
        }
        AccessTokenDto accessTokenDto;
        if (StringUtils.isNotBlank(password) && BCrypt.checkpw(password, user.getPassword())) {
            if (user.getLoginTimes() != null && user.getLoginTimes() > 0) {
                userService.update(Query.query(Criteria.where("id").is(user.getId())), Update.update("loginTimes", 0));
            }
            boolean loginSingleSessionEnable = userService.checkLoginSingleSessionEnable();
            if (loginSingleSessionEnable) {
                accessTokenService.removeAccessTokenByAuthType(user.getId(), AuthType.USERNAME_LOGIN.getValue());
            }
            accessTokenDto = accessTokenService.save(user);
        } else {
            Update update = Update.update("loginTimes", user.getLoginTimes() != null ? (user.getLoginTimes() % 6 + 1) : 1).set("loginTime", new Date());
            userService.update(Query.query(Criteria.where("id").is(user.getId())), update);
            throw new BizException(userService.checkLoginBriefTipsEnable("Incorrect.Password"));
        }
        return success(accessTokenDto);

    }

    @Operation(summary = "User logout")
    @PostMapping("/logout")
    @Audited(value = AuditAction.LOGOUT,
            action = "(#afterReturn && !(#result instanceof T(Number) && #result.longValue() > 0)) ? '-' : 'auth.logout'",
            objectId = "#root.getLoginUser()?.userId",
            objectName = "#root.getLoginUser()?.username ?: #root.getLoginUser()?.email")
    public ResponseMessage<Long> logout(HttpServletRequest request) {
        AccessTokenResolution resolution = AccessTokenResolver.resolve(request, UrlTokenMode.from(urlTokenModeValue));
        if (resolution.isFound() && StringUtils.isNotBlank(resolution.getToken())) {
            return success(accessTokenService.removeAccessToken(resolution.getToken(), getLoginUser()));
        }
        return success();
    }

    @Operation(summary = "user roles")
    @GetMapping("/roles")
    public ResponseMessage<Page<RoleDto>> roles(@RequestParam(value = "filter", required = false) String filterJson) {
        Filter filter = parseFilter(filterJson);
        if (filter == null) {
            filter = new Filter();
        }
        UserDetail userDetail = getLoginUser();
        if (!"admin@admin.com".equals(userDetail.getEmail())) {
            filter.getWhere().and("name", new BasicDBObject().append("$ne", "admin"));
        }
        Page<RoleDto> roleDtoPage = roleService.find(filter);
        List<RoleDto> items = roleDtoPage.getItems();
        if (CollectionUtils.isNotEmpty(items)) {
            List<ObjectId> userIds = items.stream().map(item -> toObjectId(item.getUserId())).collect(Collectors.toList());
            List<UserDto> userDtos = userService.findAll(Query.query(Criteria.where("_id").in(userIds)));
            items.forEach(item -> {
                userDtos.stream().filter(userDto -> userDto.getId().toHexString().equals(item.getUserId()))
                        .findFirst()
                        .ifPresent(userDto -> item.setUserEmail(userDto.getEmail()));
                long count = roleMappingService.count(Query.query(Criteria.where("principalType").is("USER").and("roleId").is(item.getId())));
                item.setUserCount(count);
            });
        }
        return success(roleDtoPage);

    }

    @Operation(summary = "user deletePermissionRoleMapping")
    @DeleteMapping("/deletePermissionRoleMapping")
    @Audited(value = AuditAction.PERMISSION_UPDATE, action = "T(com.tapdata.tm.audit.AuditSpel).mappingAction(null, #dto.data)", objectId = "T(com.tapdata.tm.audit.AuditSpel).mappingObjects(null, #dto.data)")
    public ResponseMessage<Page<RoleDto>> deletePermissionRoleMapping(@RequestParam(value = "id") String id, @RequestBody DeletePermissionRoleMappingDto dto) {
        UserDetail userDetail = getLoginUser();
        checkRoleManagementPermission(userDetail);

        roleMappingService.deleteAll(Query.query(Criteria.where("roleId").is(toObjectId(id)).and("principalType").is("PERMISSION")));
        if (CollectionUtils.isNotEmpty(dto.getData())) {
            roleMappingService.save(dto.getData(), userDetail);
        }
        return success();

    }

    @Operation(summary = "user updatePermissionRoleMapping")
    @PutMapping("/updatePermissionRoleMapping")
    @Audited(value = AuditAction.PERMISSION_UPDATE, action = "T(com.tapdata.tm.audit.AuditSpel).mappingAction(#dto.adds, #dto.deletes)", objectId = "T(com.tapdata.tm.audit.AuditSpel).mappingObjects(#dto.adds, #dto.deletes)")
    public ResponseMessage<Page<RoleDto>> updatePermissionRoleMapping(@RequestBody UpdatePermissionRoleMappingDto dto) {
        UserDetail userDetail = getLoginUser();
        checkRoleManagementPermission(userDetail);

        userService.updatePermissionRoleMapping(dto, userDetail);
        return success();

    }

    @Operation(summary = "Count instances of the model matched by where from the data source")
    @GetMapping("/count")
    public ResponseMessage<Object> count(
            @Parameter(in = ParameterIn.QUERY, description = "Criteria to match model instances")
            @RequestParam(value = "where", required = false) String whereJson) {
        Filter filter = parseFilter(whereJson);
        UserDetail userDetail = getLoginUser();
        return DataPermissionMenuEnums.UserManagement.checkAndSetFilter(
                userDetail, DataPermissionActionEnums.View, () -> {
                    long count = userService.count(filter.getWhere(), userDetail);
                    return success(new HashMap<String, Long>() {{
                        put("count", count);
                    }});
                });
    }

    @Operation(summary = "Update instances of the model matched by {{where}} from the data source")
    @PostMapping("update")
    @Audited(value = AuditAction.USER_UPDATE, objectId = "T(com.tapdata.tm.audit.AuditSpel).idFromWhere(#whereJson)")
    public ResponseMessage<Map<String, Long>> updateByWhere(@RequestParam("where") String whereJson, @RequestBody UserDto userDto) {
        UserDetail userDetail = getLoginUser();
        return dataPermissionCheckOfMenu(userDetail, DataPermissionActionEnums.Edit, () -> {
            Where where = parseWhere(whereJson);
            long count = userService.updateByWhere(where, userDto, userDetail);
            HashMap<String, Long> countValue = new HashMap<>();
            countValue.put("count", count);
            return success(countValue);
        });
    }

    @Operation(summary = "Create a new instance of the model and persist it into the data source")
    @PostMapping
    @Audited(value = AuditAction.USER_CREATE, objectId = "#result?.id", objectName = "#request.email")
    public ResponseMessage<UserDto> save(@RequestBody @Validated CreateUserRequest request) {
        UserDetail userDetail = getLoginUser();
        checkUserManagementPermission(userDetail);

        return success(userService.save(request, userDetail));
    }

    @Operation(summary = "User change password")
    @PostMapping("/change-password")
    @Audited(AuditAction.USER_CHANGE_PASSWORD)
    public ResponseMessage<Long> changePassword(@RequestBody @Validated ChangePasswordRequest request) {
        return success(userService.changePassword(request, getLoginUser()));
    }

    @Operation(summary = "Bind phone on current login user")
    @PatchMapping("/phone")
    @Audited(AuditAction.USER_UPDATE_CONTACT)
    public ResponseMessage<UserDto> updatePhone(@RequestBody @Validated BindPhoneReq bindPhoneReq) {
        return success(userService.updatePhone(getLoginUser(), bindPhoneReq));
    }
    @Operation(summary = "Bind email on current login user")
    @PatchMapping("/email")
    @Audited(AuditAction.USER_UPDATE_CONTACT)
    public ResponseMessage<UserDto> updatePhone(@RequestBody @Validated BindEmailReq bindEmailReq) {
        return success(userService.updateEmail(getLoginUser(), bindEmailReq));
    }


    @Operation(summary = "企业版重置密码,发送验证码")
    @PostMapping("/sendValidateCode")
    @IgnoreLogin
    public ResponseMessage sendValidateCode(@RequestBody ResetPasswordParam resetPasswordParam) {
        String email = resetPasswordParam.getEmail();
        if (StringUtils.isEmpty(email)) {
            throw new BizException("Email.Not.Exist");
        }

        User user = userService.findOneByEmail(email);
        if (null == user) {
            throw new BizException("User.Not.Exist");
        }
        SendStatus sendResult = userService.sendValidateCde(email);
        if (!"true".equals(sendResult.getStatus())){
            throw new BizException("Email.verify.code.Send.fail", sendResult.getErrorMessage());
        }
        return success();
    }

    @Operation(summary = "企业版重置密码")
    @PostMapping("/reset")
    @IgnoreLogin
    @Audited(value = AuditAction.USER_RESET_PASSWORD, objectName = "T(com.tapdata.tm.audit.AuditRedactor).maskAccount(#resetPasswordParam.email)")
    public ResponseMessage<Long> reset(@RequestBody ResetPasswordParam resetPasswordParam) {
        return success(userService.reset(resetPasswordParam));
    }

    @Operation(summary = "企业版重置密码")
    @DeleteMapping("{id}")
    @Audited(value = AuditAction.USER_DELETE, objectId = "#id")
    public ResponseMessage<Long> delete(@PathVariable("id") String id) {
        UserDetail userDetail = getLoginUser();
        return dataPermissionCheckOfId(userDetail, id, DataPermissionActionEnums.Delete, () -> {
            userService.delete(id, userDetail);
            return success();
        });
    }

    @Operation(summary = "test ldap login")
    @PostMapping("testLdapLogin")
    @IgnoreLogin
    @Audited(AuditAction.LDAP_TEST)
    public ResponseMessage<TestResponseDto> testLoginByLdap(@RequestBody TestLdapDto testldapDto) {
        TestResponseDto res = userService.testLoginByLdap(testldapDto);
        return success(res);
    }

    @Operation(summary = "check ldap login enable")
    @GetMapping("checkLdapLoginEnable")
    @IgnoreLogin
    public ResponseMessage<Boolean> checkADLoginEnable() {
        Boolean res = userService.checkLdapLoginEnable();
        return success(res);
    }

    @Operation(summary = "refresh access code", description = "Rotates the access code without returning it. Call POST /api/users/access-code/reveal to retrieve the new code; this sensitive read is separately audited.")
    @PostMapping("refreshAccessCode")
    @Audited(AuditAction.USER_RESET_ACCESS_CODE)
    public ResponseMessage<String> refreshAccessCode() {
        userService.refreshAccessCode(getLoginUser());
        return success();
    }

    @GetMapping("{userId}/alarmImpact")
    public ResponseMessage<AlarmImpactView> alarmImpact(@PathVariable("userId") String userId) {
        UserDetail userDetail = getLoginUser();
        return dataPermissionCheckOfMenu(userDetail, DataPermissionActionEnums.View,
                () -> success(alarmService.userAlarmImpact(userId)));
    }

    @Operation(summary = " 批量修改所属类别")
    @PatchMapping("batchUpdateListtags")
    @Audited(value = AuditAction.USER_UPDATE_TAGS, objectId = "#batchUpdateParam.id")
    public ResponseMessage<String> batchUpdateListTags( @RequestBody BatchUpdateParam batchUpdateParam) {
        UserDetail userDetail = getLoginUser();
        List<String> idList = batchUpdateParam.getId();
        List<com.tapdata.tm.commons.schema.Tag> listTags = batchUpdateParam.getListtags();
        userService.fillTagGids(listTags);
        Update update = new Update().set("listtags", listTags);
        dataPermissionCheckOfIds(userDetail, idList, DataPermissionActionEnums.Edit,
                id -> userService.update(Query.query(Criteria.where("id").is(toObjectId(id))), update, userDetail));
        return success();
    }

    private <T> T dataPermissionCheckOfMenu(UserDetail userDetail, DataPermissionActionEnums action, Supplier<T> supplier) {
        return DataPermissionHelper.check(userDetail, DataPermissionMenuEnums.UserManagement, action,
                DataPermissionDataTypeEnums.User, null, supplier,
                () -> dataPermissionUnAuth(action,Lists.newArrayList(action)));
    }

    private <T> T dataPermissionCheckOfId(UserDetail userDetail, String id, DataPermissionActionEnums action, Supplier<T> supplier) {
        return DataPermissionHelper.checkOfQuery(userDetail, DataPermissionDataTypeEnums.User, action,
                userService.dataPermissionFindById(toObjectId(id), new Field()),
                dto -> DataPermissionMenuEnums.UserManagement, supplier,
                () -> dataPermissionUnAuth(action,Lists.newArrayList(action)));
    }

    private <T> List<T> dataPermissionCheckOfIds(
            UserDetail userDetail,
            List<String> ids,
            DataPermissionActionEnums action,
            Function<String, T> supplier
    ) {
        for (String id : ids) {
            dataPermissionCheckOfId(userDetail, id, action, () -> null);
        }
        List<T> results = new ArrayList<>();
        for (String id : ids) {
            results.add(dataPermissionCheckOfId(userDetail, id, action, () -> supplier.apply(id)));
        }
        return results;
    }

    private <T> T dataPermissionUnAuth(DataPermissionActionEnums action, List<DataPermissionActionEnums> need) {
        throw new BizException("insufficient.permissions",
                needAction(DataPermissionDataTypeEnums.User, Lists.newArrayList(action)),
                needAction(DataPermissionDataTypeEnums.User, need)
        );
    }

    private void checkUserManagementPermission(UserDetail userDetail) {
        if (!checkUserPermission(DataPermissionEnumsName.V2_USER_MANAGEMENT, userDetail.getUserId())) {
            throw new BizException("NotAuthorized");
        }
    }

    private void checkRoleManagementPermission(UserDetail userDetail) {
        if (!checkUserPermission(DataPermissionEnumsName.V2_ROLE_MANAGEMENT, userDetail.getUserId())) {
            throw new BizException("NotAuthorized");
        }
    }

    private boolean checkUserPermission(String permissionName, String userId) {
        if (AppType.currentType().isCloud()) {
            return true;
        }

        return permissionService.checkCurrentUserHasPermission(permissionName, userId);
    }
}
