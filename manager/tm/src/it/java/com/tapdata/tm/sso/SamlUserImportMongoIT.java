package com.tapdata.tm.sso;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.Settings.constant.CategoryEnum;
import com.tapdata.tm.base.security.LoginUserResolver;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.role.dto.RoleDto;
import com.tapdata.tm.role.service.RoleService;
import com.tapdata.tm.sso.dto.ImportPreviewResult;
import com.tapdata.tm.sso.dto.ImportRowResult;
import com.tapdata.tm.sso.dto.SamlConfigForm;
import com.tapdata.tm.sso.service.SamlConfigService;
import com.tapdata.tm.sso.service.SamlProvisioningService;
import com.tapdata.tm.sso.service.SamlUserImportService;
import com.tapdata.tm.user.entity.User;
import com.tapdata.tm.userLog.constant.Modular;
import com.tapdata.tm.userLog.constant.Operation;
import io.tapdata.testsupport.util.ItAssertions;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.ss.usermodel.Workbook;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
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
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.web.servlet.MvcResult;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * TM-11.6 SAML XLSX 批量用户导入门控、模板下载、干跑预览、SKIP/UPDATE 模式、角色自动创建与软删重建 L1 真实 MongoDB IT。
 * <p>
 * 覆盖用例：{@code TM-11-6-L1-10} 至 {@code TM-11-6-L1-14}（承接种子 {@code TM-06-15}、{@code TM-06-16}）；
 * 并在 {@code TM-11-6-L1-13} 以 Strict XFAIL 锁定生产缺陷 {@code TAP-14148}（DEF-1）。
 */
@Tag("tm-l1")
@DisplayName("TM-11.6 SAML XLSX 批量用户导入 L1 MongoDB IT")
class SamlUserImportMongoIT extends AbstractTmIntegrationTest {

    private static final String XLSX_MIME = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet";

    @Autowired
    private SamlConfigService samlConfigService;

    @Autowired
    private SamlUserImportService samlUserImportService;

    @Autowired
    private RoleService roleService;

    @Autowired
    private ObjectMapper objectMapper;

    private UserDetail admin;
    private final List<String> cleanupEmails = new ArrayList<>();
    private final List<ObjectId> cleanupRoleIds = new ArrayList<>();
    private final List<String> cleanupRoleNames = new ArrayList<>();

    @BeforeEach
    void setUpImportSuite() {
        seed.forceBuildProfile("DAAS");
        mongoTemplate.remove(Query.query(Criteria.where("category").is(CategoryEnum.SAML.getValue())), TmTestData.COLL_SETTINGS);
        seed.evictAllCaches();
        admin = seed.seedAdminUser("saml-imp-admin-" + shortId());
    }

    @AfterEach
    void tearDownImportSuite() {
        mongoTemplate.remove(Query.query(Criteria.where("category").is(CategoryEnum.SAML.getValue())), TmTestData.COLL_SETTINGS);
        for (String email : cleanupEmails) {
            List<User> users = mongoTemplate.find(Query.query(Criteria.where("email").is(email)), User.class);
            for (User u : users) {
                mongoTemplate.remove(Query.query(Criteria.where("principalId").is(u.getId().toHexString())), TmTestData.COLL_ROLE_MAPPING);
            }
            mongoTemplate.remove(Query.query(Criteria.where("email").is(email)), TmTestData.COLL_USER);
        }
        for (String roleName : cleanupRoleNames) {
            RoleDto r = roleService.findOne(Query.query(Criteria.where("name").is(roleName)));
            if (r != null && r.getId() != null) {
                cleanupRoleIds.add(r.getId());
            }
        }
        for (ObjectId rid : cleanupRoleIds) {
            mongoTemplate.remove(Query.query(Criteria.where("roleId").is(rid)), TmTestData.COLL_ROLE_MAPPING);
            mongoTemplate.remove(Query.query(Criteria.where("_id").is(rid)), TmTestData.COLL_ROLE);
        }
        if (admin != null) {
            mongoTemplate.remove(Query.query(Criteria.where("principalId").is(admin.getUserId())), TmTestData.COLL_ROLE_MAPPING);
            mongoTemplate.remove(Query.query(Criteria.where("userId").is(admin.getUserId())), "UserLogs");
        }
        cleanupEmails.clear();
        cleanupRoleIds.clear();
        cleanupRoleNames.clear();
        seed.evictAllCaches();
    }

    @Test
    @DisplayName("TM-11-6-L1-10 (TM-06-15)：SAML 开关门控（关闭返回 403）与 XLSX 模板下载表头校验")
    void tm11_6_l1_10_samlGatingAndXlsxTemplateDownload() throws Exception {
        byte[] sampleXlsx = buildWorkbook(Collections.singletonList(new String[]{"new-" + shortId() + "@tapdata.it", "u1", ""}));
        MockMultipartFile file = new MockMultipartFile("file", "users.xlsx", XLSX_MIME, sampleXlsx);

        // 1. SAML 关闭时：模板下载、validate、confirm 均必须被 requireSamlEnabled() 拒绝（403 FORBIDDEN，TM 全局 ExceptionHandler 包装为非 ok 响应）
        setSamlEnabled(false);
        assertSamlDisabledRejected(mockMvc.perform(asUser(get("/api/sso/saml/config/user-import/template"), admin)).andReturn());
        assertSamlDisabledRejected(mockMvc.perform(asMultipartUser(multipart("/api/sso/saml/config/user-import/validate").file(file).param("mode", "SKIP"), admin)).andReturn());
        assertSamlDisabledRejected(mockMvc.perform(asMultipartUser(multipart("/api/sso/saml/config/user-import/confirm").file(file).param("mode", "SKIP"), admin)).andReturn());

        // 2. 开启 SAML 后下载模板，验证 Sheet 名与 3 列标准表头
        setSamlEnabled(true);
        MvcResult tplRes = mockMvc.perform(asUser(get("/api/sso/saml/config/user-import/template"), admin))
                .andExpect(status().isOk())
                .andReturn();
        byte[] bytes = tplRes.getResponse().getContentAsByteArray();
        assertTrue(bytes.length > 0, "模板文件不应为空");
        assertTrue(String.valueOf(tplRes.getResponse().getHeader("Content-Disposition"))
                .contains("sso-user-import-template.xlsx"));

        try (Workbook wb = new XSSFWorkbook(new ByteArrayInputStream(bytes))) {
            Sheet sheet = wb.getSheet(SamlUserImportService.TEMPLATE_SHEET);
            assertNotNull(sheet, "模板应包含名为 '" + SamlUserImportService.TEMPLATE_SHEET + "' 的工作表");
            Row header = sheet.getRow(0);
            assertNotNull(header);
            for (int i = 0; i < SamlUserImportService.TEMPLATE_HEADERS.length; i++) {
                assertEquals(SamlUserImportService.TEMPLATE_HEADERS[i], header.getCell(i).getStringCellValue());
            }
        }
    }

    @Test
    @DisplayName("TM-11-6-L1-11 (TM-06-15)：干跑预览零落库、邮箱大小写归一化与 SKIP 模式确认新建无密码用户")
    void tm11_6_l1_11_dryRunPreviewNoWritesEmailNormalizationAndSkipConfirm() throws Exception {
        setSamlEnabled(true);
        UserDetail existing = seed.seedUserWithState("imp-exist-" + shortId(), "KeepPwd#1", 0, 1, true);
        String newEmailLower = "imp-new-" + shortId() + "@tapdata.it";
        cleanupEmails.add(newEmailLower);

        byte[] xlsx = buildWorkbook(List.of(
                new String[]{"  " + existing.getEmail().toUpperCase() + "  ", "should_not_change", ""},
                new String[]{"  " + newEmailLower.toUpperCase() + "  ", "alice_saml", ""}
        ));
        MockMultipartFile file = new MockMultipartFile("file", "skip-batch.xlsx", XLSX_MIME, xlsx);

        // 1. Dry-run validate：仅预览，绝不写库
        MvcResult dryRes = mockMvc.perform(asMultipartUser(
                        multipart("/api/sso/saml/config/user-import/validate").file(file).param("mode", "SKIP"), admin))
                .andExpect(status().isOk())
                .andReturn();
        ImportPreviewResult dry = extractPreview(dryRes);
        assertTrue(dry.isDryRun());
        assertEquals(2, dry.getTotal());
        assertEquals(1, dry.getSkipCount());
        assertEquals(1, dry.getCreateCount());
        assertEquals(0, dry.getFailedCount());
        assertNull(mongoTemplate.findOne(Query.query(Criteria.where("email").is(newEmailLower)), User.class),
                "干跑 validate 不得向 User 集合落库");

        // 2. Confirm SKIP：跳过已有用户，仅新建无密码且邮箱归一化的 SAML 用户
        MvcResult confirmRes = mockMvc.perform(asMultipartUser(
                        multipart("/api/sso/saml/config/user-import/confirm").file(file).param("mode", "SKIP"), admin))
                .andExpect(status().isOk())
                .andReturn();
        ImportPreviewResult applied = extractPreview(confirmRes);
        assertFalse(applied.isDryRun());
        assertEquals(1, applied.getSkipCount());
        assertEquals(1, applied.getCreateCount());
        assertEquals(existing.getEmail().toLowerCase(), applied.getRows().get(0).getEmail());
        assertEquals(ImportRowResult.Status.SKIP, applied.getRows().get(0).getStatus());
        assertEquals(newEmailLower, applied.getRows().get(1).getEmail());
        assertEquals(ImportRowResult.Status.CREATE, applied.getRows().get(1).getStatus());

        User created = mongoTemplate.findOne(Query.query(Criteria.where("email").is(newEmailLower)), User.class);
        assertNotNull(created);
        assertEquals("alice_saml", created.getUsername());
        assertEquals(SamlProvisioningService.SOURCE_SAML, created.getSource());
        assertEquals(1, created.getAccountStatus());
        assertTrue(created.isEmailVerified());
        assertNull(created.getPassword(), "批量导入的 SAML 用户应无本地密码");

        // 确认已有用户未被 SKIP 模式修改
        Document existingDoc = seed.findDocById(TmTestData.COLL_USER, new ObjectId(existing.getUserId()));
        assertNotNull(existingDoc);
        assertEquals(existing.getUsername(), existingDoc.getString("username"));
    }

    @Test
    @DisplayName("TM-11-6-L1-12 (TM-06-16)：UPDATE 角色替换与空角色保留、单行错隔离、幂等重复导入与审计日志")
    void tm11_6_l1_12_updateModeRoleReplacementBlankPreservationErrorIsolationAndAudit() throws Exception {
        setSamlEnabled(true);
        String roleOld = "it-imp-old-" + shortId();
        String roleNew = "it-imp-new-" + shortId();
        ObjectId oldRoleId = createTestRole(roleOld, false);
        ObjectId newRoleId = createTestRole(roleNew, false);

        UserDetail uReplace = seed.seedUserWithState("imp-upd-rep-" + shortId(), "Pwd#1", 0, 1, true);
        UserDetail uPreserve = seed.seedUserWithState("imp-upd-keep-" + shortId(), "Pwd#1", 0, 1, true);
        attachRole(uReplace.getUserId(), oldRoleId);
        attachRole(uPreserve.getUserId(), oldRoleId);

        byte[] xlsx = buildWorkbook(List.of(
                new String[]{uReplace.getEmail(), "replaced_name", roleNew},
                new String[]{uPreserve.getEmail(), "preserved_name", ""},
                new String[]{"", "missing_email", roleNew},
                new String[]{"not-an-email", "bad_email", roleNew},
                new String[]{uReplace.getEmail(), "dup_in_file", roleNew}
        ));
        MockMultipartFile file = new MockMultipartFile("file", "update-batch.xlsx", XLSX_MIME, xlsx);

        MvcResult res = mockMvc.perform(asMultipartUser(
                        multipart("/api/sso/saml/config/user-import/confirm").file(file).param("mode", "UPDATE"), admin))
                .andExpect(status().isOk())
                .andReturn();
        ImportPreviewResult applied = extractPreview(res);
        assertEquals(5, applied.getTotal());
        assertEquals(2, applied.getUpdateCount(), "两条合法行应成功更新，不被错误行阻断");
        assertEquals(3, applied.getFailedCount(), "空邮箱、非法邮箱、文件内重复邮箱应逐行标 FAILED");
        assertEquals(ImportRowResult.Status.UPDATE, applied.getRows().get(0).getStatus());
        assertEquals(ImportRowResult.Status.UPDATE, applied.getRows().get(1).getStatus());
        assertEquals(ImportRowResult.Status.FAILED, applied.getRows().get(2).getStatus());
        assertEquals(ImportRowResult.Status.FAILED, applied.getRows().get(3).getStatus());
        assertEquals(ImportRowResult.Status.FAILED, applied.getRows().get(4).getStatus());

        // 1. uReplace：非空 roleNames 替换 RoleMapping 与 User.roleusers，并更新 username
        Document replacedUser = seed.findDocById(TmTestData.COLL_USER, new ObjectId(uReplace.getUserId()));
        assertEquals("replaced_name", replacedUser.getString("username"));
        assertEquals(List.of(newRoleId.toHexString()), replacedUser.getList("roleusers", String.class));
        assertEquals(0L, countUserRoleMapping(uReplace.getUserId(), oldRoleId), "旧角色映射应被替换删除");
        assertEquals(1L, countUserRoleMapping(uReplace.getUserId(), newRoleId), "新角色映射应落库");

        // 2. uPreserve：空 roleNames 保留原角色，同时更新 username
        Document preservedUser = seed.findDocById(TmTestData.COLL_USER, new ObjectId(uPreserve.getUserId()));
        assertEquals("preserved_name", preservedUser.getString("username"));
        assertEquals(1L, countUserRoleMapping(uPreserve.getUserId(), oldRoleId), "空 roleNames 应保留原有 RoleMapping");

        // 3. 重复以 SKIP 导入同一合法子集：幂等跳过且记录 BATCH_UPDATE 审计日志
        byte[] idempotentXlsx = buildWorkbook(Collections.singletonList(
                new String[]{uReplace.getEmail(), "replaced_name", roleNew}
        ));
        MockMultipartFile secondFile = new MockMultipartFile("file", "idempotent-skip.xlsx", XLSX_MIME, idempotentXlsx);
        MvcResult secondRes = mockMvc.perform(asMultipartUser(
                        multipart("/api/sso/saml/config/user-import/confirm").file(secondFile).param("mode", "SKIP"), admin))
                .andExpect(status().isOk())
                .andReturn();
        ImportPreviewResult secondPreview = extractPreview(secondRes);
        assertEquals(1, secondPreview.getSkipCount());
        assertEquals(0, secondPreview.getCreateCount());

        long batchAuditCount = mongoTemplate.count(
                Query.query(Criteria.where("action").is(com.tapdata.tm.audit.AuditAction.USER_IMPORT.getKey())
                        .and("userId").is(admin.getUserId())),
                com.tapdata.tm.userLog.entity.UserLogs.class);
        assertTrue(batchAuditCount >= 2L, "两次 confirm 导入均应写入 UserLogs user.import 审计记录，实际=" + batchAuditCount);
    }

    @Test
    @DisplayName("TM-11-6-L1-13：CREATE 模式自动创建缺失角色并锁定操作者 RoleMapping 污染缺陷（TAP-14148）")
    void tm11_6_l1_13_createModeAutoCreatesRolesAndLocksActorRoleMappingPollutionDefect() throws Exception {
        setSamlEnabled(true);
        ObjectId defaultRoleId = createTestRole("it-imp-default-" + shortId(), true);
        long adminDefaultRoleBefore = countUserRoleMapping(admin.getUserId(), defaultRoleId);

        String email = "imp-create-role-" + shortId() + "@tapdata.it";
        String autoRoleName = "it-imp-autorole-" + shortId();
        cleanupEmails.add(email);
        cleanupRoleNames.add(autoRoleName);

        byte[] xlsx = buildWorkbook(Collections.singletonList(
                new String[]{email, "auto_role_user", autoRoleName}
        ));
        MockMultipartFile file = new MockMultipartFile("file", "create-role.xlsx", XLSX_MIME, xlsx);

        ObjectId preSeededRoleId = null;
        if (!isEnterpriseRuntime()) {
            // OSS 版 RoleServiceImpl#save 抛出 TapOssNonSupportFunctionException；先验证未建角色时单行标 FAILED，再预置角色走完 CREATE 与 DEF-1 校验
            MvcResult ossFailRes = mockMvc.perform(asMultipartUser(
                            multipart("/api/sso/saml/config/user-import/confirm").file(file).param("mode", "SKIP"), admin))
                    .andExpect(status().isOk())
                    .andReturn();
            ImportPreviewResult ossFailPreview = extractPreview(ossFailRes);
            assertEquals(1, ossFailPreview.getFailedCount(), "OSS 缺失角色时单行应标 FAILED 而非抛未捕获异常");
            preSeededRoleId = createTestRole(autoRoleName, false);
        }

        MvcResult res = mockMvc.perform(asMultipartUser(
                        multipart("/api/sso/saml/config/user-import/confirm").file(file).param("mode", "SKIP"), admin))
                .andExpect(status().isOk())
                .andReturn();
        ImportPreviewResult applied = extractPreview(res);
        assertEquals(1, applied.getCreateCount());

        ObjectId boundRoleId;
        if (isEnterpriseRuntime()) {
            RoleDto autoRole = roleService.findOne(Query.query(Criteria.where("name").is(autoRoleName)));
            assertNotNull(autoRole, "导入新建用户时缺失角色应自动创建");
            assertEquals(SamlProvisioningService.AUTO_ROLE_DESCRIPTION, autoRole.getDescription());
            boundRoleId = autoRole.getId();
        } else {
            boundRoleId = preSeededRoleId;
        }

        User created = mongoTemplate.findOne(Query.query(Criteria.where("email").is(email)), User.class);
        assertNotNull(created);
        assertEquals(1L, countUserRoleMapping(created.getId().toHexString(), boundRoleId),
                "新导入用户应绑定角色");

        // 锁定 DEF-1 (TAP-14148)：操作管理员 admin 的 RoleMapping 被污染写入 register_user_default=true 角色
        long adminDefaultRoleAfter = countUserRoleMapping(admin.getUserId(), defaultRoleId);
        long addedPollution = adminDefaultRoleAfter - adminDefaultRoleBefore;

        ItAssertions.expectKnownDefectAssertion(
                "TAP-14148",
                "SAML 批量导入 CREATE 经由 UserServiceImpl#save(source=createSaml) 误将 register_user_default 角色写入操作管理员 RoleMapping",
                "expected: <0> but was: <1>",
                () -> assertEquals(0L, addedPollution,
                        "批量导入新建 SAML 用户不应向操作管理员写入额外 register_user_default RoleMapping")
        );
    }

    @Test
    @DisplayName("TM-11-6-L1-14：软删除用户同邮箱重建与空文件/坏 XLSX/空白行边界校验")
    void tm11_6_l1_14_softDeletedUserRecreationAndEdgeCases() throws Exception {
        setSamlEnabled(true);
        String recycledEmail = "imp-recycled-" + shortId() + "@tapdata.it";
        cleanupEmails.add(recycledEmail);

        // 1. 预置一条软删除用户（isDeleted=true）
        ObjectId deletedId = new ObjectId();
        Document softDeleted = new Document("_id", deletedId)
                .append("userId", deletedId.toHexString())
                .append("username", "old_deleted_user")
                .append("email", recycledEmail)
                .append("accountStatus", 1)
                .append("isDeleted", true)
                .append("createAt", new Date());
        mongoTemplate.getCollection(TmTestData.COLL_USER).insertOne(softDeleted);

        // 含空白行 + 软删除同邮箱行
        byte[] xlsx = buildWorkbook(List.of(
                new String[]{"", "", ""},
                new String[]{recycledEmail, "recreated_user", ""}
        ));
        MockMultipartFile file = new MockMultipartFile("file", "recreate.xlsx", XLSX_MIME, xlsx);

        MvcResult res = mockMvc.perform(asMultipartUser(
                        multipart("/api/sso/saml/config/user-import/confirm").file(file).param("mode", "SKIP"), admin))
                .andExpect(status().isOk())
                .andReturn();
        ImportPreviewResult applied = extractPreview(res);
        assertEquals(1, applied.getTotal(), "纯空白行应被忽略");
        assertEquals(1, applied.getCreateCount(), "同邮箱软删除用户不应阻断新建，应走 CREATE");

        User activeRecreated = mongoTemplate.findOne(
                Query.query(Criteria.where("email").is(recycledEmail)
                        .orOperator(Criteria.where("isDeleted").is(false), Criteria.where("isDeleted").exists(false))),
                User.class);
        assertNotNull(activeRecreated);
        assertNotEquals(deletedId, activeRecreated.getId(), "应创建全新 User 记录而非复活旧软删记录");
        assertEquals("recreated_user", activeRecreated.getUsername());

        // 2. 空文件与损坏非 XLSX 字节应抛出 IllegalArgumentException
        MockMultipartFile emptyFile = new MockMultipartFile("file", "empty.xlsx", XLSX_MIME, new byte[0]);
        assertThrows(IllegalArgumentException.class,
                () -> samlUserImportService.validate(emptyFile, SamlUserImportService.ImportMode.SKIP, admin));

        MockMultipartFile corruptFile = new MockMultipartFile("file", "corrupt.xlsx", XLSX_MIME,
                "not-a-valid-zip-xlsx".getBytes(StandardCharsets.UTF_8));
        assertThrows(IllegalArgumentException.class,
                () -> samlUserImportService.validate(corruptFile, SamlUserImportService.ImportMode.SKIP, admin));
    }

    private void setSamlEnabled(boolean enabled) {
        SamlConfigForm form = new SamlConfigForm();
        form.setEnabled(enabled);
        samlConfigService.saveConfig(form);
        seed.evictAllCaches();
    }

    private void assertSamlDisabledRejected(MvcResult res) throws Exception {
        int status = res.getResponse().getStatus();
        if (status == 403) {
            return;
        }
        String body = res.getResponse().getContentAsString();
        JsonNode root = objectMapper.readTree(body);
        assertNotEquals("ok", root.path("code").asText(), "SAML 关闭时不应返回 ok: " + body);
        assertTrue(body.contains("403 FORBIDDEN") || body.contains("SAML user import is unavailable"),
                "SAML 关闭时应返回 403 FORBIDDEN 拒绝信息: " + body);
    }

    private ImportPreviewResult extractPreview(MvcResult result) throws Exception {
        JsonNode data = objectMapper.readTree(result.getResponse().getContentAsString()).path("data");
        return objectMapper.treeToValue(data, ImportPreviewResult.class);
    }

    private byte[] buildWorkbook(List<String[]> rows) throws Exception {
        try (Workbook wb = new XSSFWorkbook(); ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            Sheet sheet = wb.createSheet(SamlUserImportService.TEMPLATE_SHEET);
            Row header = sheet.createRow(0);
            for (int i = 0; i < SamlUserImportService.TEMPLATE_HEADERS.length; i++) {
                header.createCell(i).setCellValue(SamlUserImportService.TEMPLATE_HEADERS[i]);
            }
            for (int r = 0; r < rows.size(); r++) {
                Row row = sheet.createRow(r + 1);
                String[] vals = rows.get(r);
                for (int c = 0; c < vals.length; c++) {
                    if (vals[c] != null) {
                        row.createCell(c).setCellValue(vals[c]);
                    }
                }
            }
            wb.write(out);
            return out.toByteArray();
        }
    }

    private ObjectId createTestRole(String roleName, boolean registerUserDefault) {
        ObjectId id = new ObjectId();
        Document doc = new Document("_id", id)
                .append("name", roleName)
                .append("description", "TM-11.6 import IT role")
                .append("register_user_default", registerUserDefault)
                .append("is_deleted", false)
                .append("createAt", new Date());
        mongoTemplate.getCollection(TmTestData.COLL_ROLE).insertOne(doc);
        cleanupRoleIds.add(id);
        return id;
    }

    private void attachRole(String userId, ObjectId roleId) {
        mongoTemplate.getCollection(TmTestData.COLL_ROLE_MAPPING).insertOne(new Document("_id", new ObjectId())
                .append("principalType", "USER")
                .append("principalId", userId)
                .append("roleId", roleId));
    }

    private long countUserRoleMapping(String userId, ObjectId roleId) {
        return mongoTemplate.count(
                Query.query(Criteria.where("principalId").is(userId)
                        .and("principalType").is("USER")
                        .and("roleId").is(roleId)),
                TmTestData.COLL_ROLE_MAPPING);
    }

    private static org.springframework.test.web.servlet.request.MockMultipartHttpServletRequestBuilder asMultipartUser(
            org.springframework.test.web.servlet.request.MockMultipartHttpServletRequestBuilder builder, UserDetail user) {
        builder.locale(Locale.US);
        builder.header("Accept-Language", "en-US");
        builder.requestAttr(LoginUserResolver.LOGIN_USER_ATTRIBUTE, user);
        return builder;
    }

    private static String shortId() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }
}
