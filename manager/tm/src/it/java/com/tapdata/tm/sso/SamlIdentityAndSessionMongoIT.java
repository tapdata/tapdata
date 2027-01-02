package com.tapdata.tm.sso;

import com.tapdata.tm.Settings.constant.CategoryEnum;
import com.tapdata.tm.accessToken.dto.AccessTokenDto;
import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.accessToken.service.AccessTokenService;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.role.dto.RoleDto;
import com.tapdata.tm.role.service.RoleService;
import com.tapdata.tm.sso.dto.SamlAuthenticatedSubject;
import com.tapdata.tm.sso.dto.SamlConfigForm;
import com.tapdata.tm.sso.entity.SsoExternalIdentity;
import com.tapdata.tm.sso.entity.SsoSession;
import com.tapdata.tm.sso.service.SamlConfigService;
import com.tapdata.tm.sso.service.SamlIdentityResolver;
import com.tapdata.tm.sso.service.SamlLoginError;
import com.tapdata.tm.sso.service.SamlLoginException;
import com.tapdata.tm.sso.service.SamlProvisioningService;
import com.tapdata.tm.sso.service.SamlSessionService;
import com.tapdata.tm.sso.service.SamlSessionServiceImpl;
import com.tapdata.tm.user.entity.User;
import com.tapdata.tm.user.service.UserService;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;

import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * TM-11.6 SAML 身份解析、JIT 自动预配与角色同步、SsoSession 生命周期与删除级联 L1 真实 MongoDB 集成测试。
 * <p>
 * 覆盖用例：{@code TM-11-6-L1-06} 至 {@code TM-11-6-L1-09}；并在 {@code TM-11-6-L1-07} 以 Strict XFAIL
 * 锁定生产缺陷 {@code TAP-14148}（DEF-1：{@code UserServiceImpl.save} 污染操作者 RoleMapping）。
 */
@Tag("tm-l1")
@DisplayName("TM-11.6 SAML 身份解析、JIT 预配、会话生命周期与删除级联 L1 MongoDB IT")
class SamlIdentityAndSessionMongoIT extends AbstractTmIntegrationTest {

    private static final String COLL_SSO_EXTERNAL_IDENTITY = "SsoExternalIdentity";
    private static final String COLL_SSO_SESSION = "SsoSession";
    private static final String SYSTEM_ACTOR_EMAIL = "admin@admin.com";

    @Autowired
    private SamlConfigService samlConfigService;

    @Autowired
    private SamlIdentityResolver samlIdentityResolver;

    @Autowired
    private SamlProvisioningService samlProvisioningService;

    @Autowired
    private SamlSessionService samlSessionService;

    @Autowired
    private AccessTokenService accessTokenService;

    @Autowired
    private UserService userService;

    @Autowired
    private RoleService roleService;

    private final List<ObjectId> cleanupUserIds = new ArrayList<>();
    private final List<ObjectId> cleanupRoleIds = new ArrayList<>();
    private final List<String> cleanupAccessTokens = new ArrayList<>();
    private final List<String> cleanupIdpEntityIds = new ArrayList<>();
    private final List<String> cleanupRoleMappingPrincipals = new ArrayList<>();

    @BeforeEach
    void setUpIdentitySuite() {
        seed.forceBuildProfile("DAAS");
        mongoTemplate.remove(Query.query(Criteria.where("category").is(CategoryEnum.SAML.getValue())), TmTestData.COLL_SETTINGS);
        seed.evictAllCaches();
    }

    @AfterEach
    void tearDownIdentitySuite() {
        mongoTemplate.remove(Query.query(Criteria.where("category").is(CategoryEnum.SAML.getValue())), TmTestData.COLL_SETTINGS);
        for (String idp : cleanupIdpEntityIds) {
            mongoTemplate.remove(Query.query(Criteria.where("idpEntityId").is(idp)), COLL_SSO_EXTERNAL_IDENTITY);
            mongoTemplate.remove(Query.query(Criteria.where("idpEntityId").is(idp)), COLL_SSO_SESSION);
        }
        for (String token : cleanupAccessTokens) {
            mongoTemplate.remove(Query.query(Criteria.where("_id").is(token)), TmTestData.COLL_ACCESS_TOKEN);
            mongoTemplate.remove(Query.query(Criteria.where("accessTokenId").is(token)), COLL_SSO_SESSION);
        }
        for (String principalId : cleanupRoleMappingPrincipals) {
            mongoTemplate.remove(Query.query(Criteria.where("principalId").is(principalId)), TmTestData.COLL_ROLE_MAPPING);
        }
        for (ObjectId uid : cleanupUserIds) {
            mongoTemplate.remove(Query.query(Criteria.where("principalId").is(uid.toHexString())), TmTestData.COLL_ROLE_MAPPING);
            mongoTemplate.remove(Query.query(Criteria.where("tapdataUserId").is(uid.toHexString())), COLL_SSO_EXTERNAL_IDENTITY);
            mongoTemplate.remove(Query.query(Criteria.where("_id").is(uid)), TmTestData.COLL_USER);
        }
        for (ObjectId rid : cleanupRoleIds) {
            mongoTemplate.remove(Query.query(Criteria.where("roleId").is(rid)), TmTestData.COLL_ROLE_MAPPING);
            mongoTemplate.remove(Query.query(Criteria.where("_id").is(rid)), TmTestData.COLL_ROLE);
        }
        cleanupUserIds.clear();
        cleanupRoleIds.clear();
        cleanupAccessTokens.clear();
        cleanupIdpEntityIds.clear();
        cleanupRoleMappingPrincipals.clear();
        seed.evictAllCaches();
    }

    @Test
    @DisplayName("TM-11-6-L1-06：SamlIdentityResolver 绑定优先、大小写邮箱归一化、账号状态门禁与关闭 JIT 拒登")
    void tm11_6_l1_06_identityResolverBindingPriorityEmailNormalizationAndStatusGates() {
        String idpId = "https://idp-l1-06.tapdata.it/" + UUID.randomUUID();
        cleanupIdpEntityIds.add(idpId);

        SamlConfigForm cfg = new SamlConfigForm();
        cfg.setEnabled(true);
        cfg.setJitProvisioningEnabled(false);
        cfg.setClaimEmail("mail");
        samlConfigService.saveConfig(cfg);
        seed.evictAllCaches();

        // 1. 邮箱归一化匹配现有活跃用户并自动落库 SsoExternalIdentity 绑定
        UserDetail activeDetail = seed.seedUserWithState("saml-l1-06-active-" + shortId(), "Pass#123456", 0, 1, true);
        String mixedCaseEmail = activeDetail.getEmail().toUpperCase();
        SamlAuthenticatedSubject firstLogin = subject(idpId, "opaque-nameid-06", Map.of("mail", List.of("  " + mixedCaseEmail + "  ")));

        User resolved = samlIdentityResolver.resolve(firstLogin);
        assertEquals(activeDetail.getUserId(), resolved.getId().toHexString(), "混合大小写邮箱应归一化匹配既有用户");
        SsoExternalIdentity binding = mongoTemplate.findOne(
                Query.query(Criteria.where("idpEntityId").is(idpId).and("nameId").is("opaque-nameid-06")),
                SsoExternalIdentity.class);
        assertNotNull(binding, "首次按邮箱匹配成功后应自动创建 SsoExternalIdentity 绑定");
        assertEquals(activeDetail.getUserId(), binding.getTapdataUserId());

        // 2. 既有绑定优先于邮箱属性（即使 claimEmail 换成了别人邮箱，也返回绑定用户）
        UserDetail otherUser = seed.seedUserWithState("saml-l1-06-other-" + shortId(), "Pass#123456", 0, 1, true);
        SamlAuthenticatedSubject secondLogin = subject(idpId, "opaque-nameid-06", Map.of("mail", List.of(otherUser.getEmail())));
        User resolvedByBinding = samlIdentityResolver.resolve(secondLogin);
        assertEquals(activeDetail.getUserId(), resolvedByBinding.getId().toHexString(), "既有 SsoExternalIdentity 绑定应优先于邮箱查找");

        // 3. 禁用账号（accountStatus=0）拒绝登录 -> USER_DISABLED
        UserDetail disabledUser = seed.seedUserWithState("saml-l1-06-disabled-" + shortId(), "Pass#123456", 0, 0, true);
        SamlLoginException disabledEx = assertThrows(SamlLoginException.class,
                () -> samlIdentityResolver.resolve(subject(idpId, disabledUser.getEmail(), Map.of())));
        assertEquals(SamlLoginError.USER_DISABLED.getCode(), disabledEx.getCode());

        // 4. 待审核账号（accountStatus=2）拒绝登录 -> USER_PENDING
        UserDetail pendingUser = seed.seedUserWithState("saml-l1-06-pending-" + shortId(), "Pass#123456", 0, 2, true);
        SamlLoginException pendingEx = assertThrows(SamlLoginException.class,
                () -> samlIdentityResolver.resolve(subject(idpId, pendingUser.getEmail(), Map.of())));
        assertEquals(SamlLoginError.USER_PENDING.getCode(), pendingEx.getCode());

        // 5. 关闭 JIT 时未知邮箱拒绝登录 -> USER_NOT_FOUND
        SamlLoginException notFoundEx = assertThrows(SamlLoginException.class,
                () -> samlIdentityResolver.resolve(subject(idpId, "unknown-" + shortId() + "@tapdata.it", Map.of())));
        assertEquals(SamlLoginError.USER_NOT_FOUND.getCode(), notFoundEx.getCode());
    }

    @Test
    @DisplayName("TM-11-6-L1-07：JIT 自动预配新建无密码 SAML 用户与角色创建，并锁定操作者 RoleMapping 污染缺陷（TAP-14148）")
    void tm11_6_l1_07_jitProvisioningCreatesUserAndLocksActorRoleMappingPollutionDefect() {
        String idpId = "https://idp-l1-07.tapdata.it/" + UUID.randomUUID();
        cleanupIdpEntityIds.add(idpId);

        // 确保 SYSTEM_ACTOR (admin@admin.com) 存在且有 register_user_default=true 角色用于验证 DEF-1
        UserDetail systemActor = ensureSystemActorExists();
        ObjectId defaultRoleId = createTestRole("it-saml-default-role-" + shortId(), true);

        // 记录操作者（SYSTEM_ACTOR）在 JIT 预配前拥有该默认角色的 RoleMapping 数量
        long actorRoleCountBefore = mongoTemplate.count(
                Query.query(Criteria.where("principalId").is(systemActor.getUserId())
                        .and("principalType").is("USER")
                        .and("roleId").is(defaultRoleId)),
                TmTestData.COLL_ROLE_MAPPING);

        SamlConfigForm cfg = new SamlConfigForm();
        cfg.setEnabled(true);
        cfg.setJitProvisioningEnabled(true);
        cfg.setClaimUsername("preferred_username");
        cfg.setClaimGroups("groups");
        samlConfigService.saveConfig(cfg);
        seed.evictAllCaches();

        String newEmail = "jit-" + shortId() + "@tapdata.it";
        String autoRoleName = "it-saml-jit-group-" + shortId();
        SamlAuthenticatedSubject jitSubject = subject(idpId, newEmail.toUpperCase(), Map.of(
                "preferred_username", List.of("jit_alice"),
                "groups", List.of(autoRoleName)
        ));

        ObjectId preSeededRoleId = null;
        if (!isEnterpriseRuntime()) {
            // OSS 版 RoleServiceImpl#save 抛出 TapOssNonSupportFunctionException；先验证该边界，再预置角色走完 JIT 预配与 DEF-1 校验
            com.tapdata.tm.base.exception.BizException ossEx = assertThrows(
                    com.tapdata.tm.base.exception.BizException.class,
                    () -> samlIdentityResolver.resolve(jitSubject),
                    "OSS 运行时自动创建缺失角色应触发 TapOssNonSupportFunctionException");
            assertEquals("TapOssNonSupportFunctionException", ossEx.getErrorCode());
            preSeededRoleId = createTestRole(autoRoleName, false);
        }

        User created = samlIdentityResolver.resolve(jitSubject);
        assertNotNull(created);
        cleanupUserIds.add(created.getId());

        // 验证新用户核心契约
        assertEquals(newEmail, created.getEmail());
        assertEquals("jit_alice", created.getUsername());
        assertEquals(SamlProvisioningService.SOURCE_SAML, created.getSource());
        assertEquals(1, created.getAccountStatus());
        assertTrue(created.isEmailVerified());
        assertNull(created.getPassword(), "SAML JIT 预配用户应无本地密码");

        // 验证角色绑定（Enterprise 自动创建缺失角色；OSS 复用已存在角色）
        ObjectId boundRoleId;
        if (isEnterpriseRuntime()) {
            RoleDto autoRole = roleService.findOne(Query.query(Criteria.where("name").is(autoRoleName)));
            assertNotNull(autoRole, "claimGroups 中不存在的角色应自动创建");
            cleanupRoleIds.add(autoRole.getId());
            assertEquals(SamlProvisioningService.AUTO_ROLE_DESCRIPTION, autoRole.getDescription());
            assertFalse(Boolean.TRUE.equals(autoRole.getRegisterUserDefault()));
            boundRoleId = autoRole.getId();
        } else {
            boundRoleId = preSeededRoleId;
        }

        long newUserMappings = mongoTemplate.count(
                Query.query(Criteria.where("principalId").is(created.getId().toHexString())
                        .and("principalType").is("USER")
                        .and("roleId").is(boundRoleId)),
                TmTestData.COLL_ROLE_MAPPING);
        assertEquals(1L, newUserMappings, "新 JIT 用户应绑定分组角色");

        // 验证 SsoExternalIdentity 已落库
        assertNotNull(mongoTemplate.findOne(
                Query.query(Criteria.where("idpEntityId").is(idpId).and("tapdataUserId").is(created.getId().toHexString())),
                SsoExternalIdentity.class));

        // 锁定 DEF-1 (TAP-14148)：UserServiceImpl.java:542-557 将 register_user_default 角色误写入 SYSTEM_ACTOR 的 RoleMapping
        long actorRoleCountAfter = mongoTemplate.count(
                Query.query(Criteria.where("principalId").is(systemActor.getUserId())
                        .and("principalType").is("USER")
                        .and("roleId").is(defaultRoleId)),
                TmTestData.COLL_ROLE_MAPPING);
        long addedPollution = actorRoleCountAfter - actorRoleCountBefore;

        ItAssertions.expectKnownDefectAssertion(
                "TAP-14148",
                "UserServiceImpl#save 在 source=createSaml 时将 register_user_default=true 角色误写入操作者(SYSTEM_ACTOR) RoleMapping",
                "expected: <0> but was: <1>",
                () -> assertEquals(0L, addedPollution,
                        "JIT 预配新 SAML 用户绝不应向操作者 SYSTEM_ACTOR 写入额外 register_user_default RoleMapping")
        );
    }

    @Test
    @DisplayName("TM-11-6-L1-08：SamlSessionService 按令牌/按 (nameId, sessionIndex)/按 nameId 全量吊销与过期会话定时清理")
    void tm11_6_l1_08_sessionLifecycleRevocationAndExpiredCleanup() {
        String idpId = "https://idp-l1-08.tapdata.it/" + UUID.randomUUID();
        cleanupIdpEntityIds.add(idpId);
        UserDetail u = seed.seedUserWithState("saml-l1-08-" + shortId(), "Pass#123456", 0, 1, true);
        User userEntity = mongoTemplate.findById(new ObjectId(u.getUserId()), User.class);
        assertNotNull(userEntity);

        // 1. terminateByAccessToken 同时吊销 AccessToken 与 SsoSession
        AccessTokenDto tok1 = accessTokenService.save(userEntity, AuthType.SAML_LOGIN.getValue());
        cleanupAccessTokens.add(tok1.getId());
        insertSession(idpId, u.getEmail(), "sess-1", tok1.getId(), u.getUserId(), new Date(System.currentTimeMillis() + 300_000L));

        assertEquals(1L, samlSessionService.terminateByAccessToken(tok1.getId()));
        assertNull(accessTokenService.validate(tok1.getId()), "吊销后 AccessToken 应失效");
        assertNull(mongoTemplate.findOne(Query.query(Criteria.where("accessTokenId").is(tok1.getId())), SsoSession.class));

        // 2. terminate(nameId, sessionIndex) 仅精确吊销匹配 sessionIndex 的会话，不影响同用户的另一会话
        AccessTokenDto tok2 = accessTokenService.save(userEntity, AuthType.SAML_LOGIN.getValue());
        AccessTokenDto tok3 = accessTokenService.save(userEntity, AuthType.SAML_LOGIN.getValue());
        cleanupAccessTokens.add(tok2.getId());
        cleanupAccessTokens.add(tok3.getId());
        insertSession(idpId, u.getEmail(), "sess-2", tok2.getId(), u.getUserId(), new Date(System.currentTimeMillis() + 300_000L));
        insertSession(idpId, u.getEmail(), "sess-3", tok3.getId(), u.getUserId(), new Date(System.currentTimeMillis() + 300_000L));

        assertEquals(1L, samlSessionService.terminate(u.getEmail(), "sess-2"));
        assertNull(accessTokenService.validate(tok2.getId()), "sess-2 对应令牌应被吊销");
        assertNotNull(accessTokenService.validate(tok3.getId()), "同用户另一会话 sess-3 令牌应保持有效");

        // 3. terminate(nameId, null) 吊销该 nameId 剩余全部会话
        assertEquals(1L, samlSessionService.terminate(u.getEmail(), null));
        assertNull(accessTokenService.validate(tok3.getId()));

        // 4. isExpired 与 cleanupExpiredSessions() 精确清理过期会话，保留未过期会话
        AccessTokenDto expiredTok = accessTokenService.save(userEntity, AuthType.SAML_LOGIN.getValue());
        AccessTokenDto activeTok = accessTokenService.save(userEntity, AuthType.SAML_LOGIN.getValue());
        cleanupAccessTokens.add(expiredTok.getId());
        cleanupAccessTokens.add(activeTok.getId());
        SsoSession expiredSession = insertSession(idpId, u.getEmail(), "sess-exp", expiredTok.getId(), u.getUserId(),
                new Date(System.currentTimeMillis() - 60_000L));
        SsoSession activeSession = insertSession(idpId, u.getEmail(), "sess-act", activeTok.getId(), u.getUserId(),
                new Date(System.currentTimeMillis() + 600_000L));

        assertTrue(samlSessionService.isExpired(expiredSession));
        assertFalse(samlSessionService.isExpired(activeSession));
        ((SamlSessionServiceImpl) samlSessionService).cleanupExpiredSessions();

        assertNull(mongoTemplate.findOne(Query.query(Criteria.where("accessTokenId").is(expiredTok.getId())), SsoSession.class),
                "过期 SsoSession 应被 cleanupExpiredSessions 清除");
        assertNull(accessTokenService.validate(expiredTok.getId()), "过期 SsoSession 关联的 AccessToken 应被吊销");
        assertNotNull(mongoTemplate.findOne(Query.query(Criteria.where("accessTokenId").is(activeTok.getId())), SsoSession.class),
                "未过期 SsoSession 不应被误删");
        assertNotNull(accessTokenService.validate(activeTok.getId()), "未过期 SsoSession 关联的 AccessToken 应保持有效");
    }

    @Test
    @DisplayName("TM-11-6-L1-09：UserServiceImpl.delete 逻辑删除级联清理 SsoExternalIdentity 与 RoleMapping，防僵尸绑定复活")
    void tm11_6_l1_09_userDeleteCascadesSsoExternalIdentityAndPreventsResurrection() {
        String idpId = "https://idp-l1-09.tapdata.it/" + UUID.randomUUID();
        cleanupIdpEntityIds.add(idpId);

        SamlConfigForm cfg = new SamlConfigForm();
        cfg.setEnabled(true);
        cfg.setJitProvisioningEnabled(false);
        samlConfigService.saveConfig(cfg);
        seed.evictAllCaches();

        UserDetail admin = seed.seedAdminUser("saml-del-admin-" + shortId());
        UserDetail target = seed.seedUserWithState("saml-del-target-" + shortId(), "Pass#123456", 0, 1, true);
        ObjectId roleId = createTestRole("it-saml-del-role-" + shortId(), false);
        Document mappingDoc = new Document("_id", new ObjectId())
                .append("principalType", "USER")
                .append("principalId", target.getUserId())
                .append("roleId", roleId);
        mongoTemplate.getCollection(TmTestData.COLL_ROLE_MAPPING).insertOne(mappingDoc);
        cleanupRoleMappingPrincipals.add(target.getUserId());

        // 首次解析建立 SsoExternalIdentity 绑定
        User resolved = samlIdentityResolver.resolve(subject(idpId, target.getEmail(), Map.of()));
        assertEquals(target.getUserId(), resolved.getId().toHexString());
        assertEquals(1L, mongoTemplate.count(
                Query.query(Criteria.where("tapdataUserId").is(target.getUserId())), COLL_SSO_EXTERNAL_IDENTITY));

        // 逻辑删除用户
        userService.delete(target.getUserId(), admin);

        // 验证 isDeleted=true、SsoExternalIdentity 级联删除、RoleMapping 级联删除
        Document deletedDoc = seed.findDocById(TmTestData.COLL_USER, new ObjectId(target.getUserId()));
        assertNotNull(deletedDoc);
        assertEquals(Boolean.TRUE, deletedDoc.getBoolean("isDeleted"));
        assertEquals(0L, mongoTemplate.count(
                Query.query(Criteria.where("tapdataUserId").is(target.getUserId())), COLL_SSO_EXTERNAL_IDENTITY),
                "逻辑删除用户必须级联清理 SsoExternalIdentity 外部绑定");
        assertEquals(0L, mongoTemplate.count(
                Query.query(Criteria.where("principalId").is(target.getUserId()).and("principalType").is("USER")),
                TmTestData.COLL_ROLE_MAPPING),
                "逻辑删除用户必须级联清理 RoleMapping");

        // 再次用相同 NameID 登录（关闭 JIT）：不得复活已删除用户
        SamlLoginException ex = assertThrows(SamlLoginException.class,
                () -> samlIdentityResolver.resolve(subject(idpId, target.getEmail(), Map.of())));
        assertEquals(SamlLoginError.USER_NOT_FOUND.getCode(), ex.getCode());
    }

    private SamlAuthenticatedSubject subject(String idpEntityId, String nameId, Map<String, List<String>> attrs) {
        SamlAuthenticatedSubject s = new SamlAuthenticatedSubject();
        s.setIdpEntityId(idpEntityId);
        s.setNameId(nameId);
        s.setNameIdFormat("urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress");
        s.setAttributes(attrs);
        return s;
    }

    private SsoSession insertSession(String idpId, String nameId, String sessionIndex, String accessTokenId,
                                     String userId, Date sessionNotOnOrAfter) {
        SsoSession s = new SsoSession();
        s.setIdpEntityId(idpId);
        s.setNameId(nameId);
        s.setSessionIndex(sessionIndex);
        s.setAccessTokenId(accessTokenId);
        s.setUserId(userId);
        s.setCreatedAt(new Date());
        s.setSessionNotOnOrAfter(sessionNotOnOrAfter);
        return mongoTemplate.insert(s);
    }

    private UserDetail ensureSystemActorExists() {
        UserDetail existing = userService.loadUserByUsername(SYSTEM_ACTOR_EMAIL);
        if (existing != null) {
            return existing;
        }
        ObjectId id = new ObjectId();
        Document doc = new Document("_id", id)
                .append("userId", id.toHexString())
                .append("customId", id.toHexString())
                .append("username", "admin")
                .append("email", SYSTEM_ACTOR_EMAIL)
                .append("password", "it-secret-hash")
                .append("role", 1)
                .append("accountStatus", 1)
                .append("emailVerified", true)
                .append("isDeleted", false)
                .append("createAt", new Date());
        mongoTemplate.getCollection(TmTestData.COLL_USER).insertOne(doc);
        cleanupUserIds.add(id);
        return userService.loadUserByUsername(SYSTEM_ACTOR_EMAIL);
    }

    private ObjectId createTestRole(String roleName, boolean registerUserDefault) {
        ObjectId id = new ObjectId();
        Document doc = new Document("_id", id)
                .append("name", roleName)
                .append("description", "TM-11.6 IT role")
                .append("register_user_default", registerUserDefault)
                .append("is_deleted", false)
                .append("createAt", new Date());
        mongoTemplate.getCollection(TmTestData.COLL_ROLE).insertOne(doc);
        cleanupRoleIds.add(id);
        return id;
    }

    private static String shortId() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }
}
