package com.tapdata.tm.system.api.service;

import com.alibaba.fastjson.JSON;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.module.entity.Path;
import com.tapdata.tm.modules.entity.ModulesEntity;
import com.tapdata.tm.modules.repository.ModulesRepository;
import com.tapdata.tm.modules.service.ModulesService;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.IDataPermissionHelper;
import com.tapdata.tm.system.api.controller.ApiDebugController;
import com.tapdata.tm.system.api.controller.TextEncryptionRuleController;
import com.tapdata.tm.system.api.dto.DebugDto;
import com.tapdata.tm.system.api.dto.TextEncryptionRuleDto;
import com.tapdata.tm.system.api.entity.TextEncryptionRuleEntity;
import com.tapdata.tm.system.api.enums.OutputType;
import com.tapdata.tm.system.api.enums.RuleType;
import com.tapdata.tm.system.api.repository.TextEncryptionRuleRepository;
import com.tapdata.tm.system.api.utils.TextEncryptionUtil;
import com.tapdata.tm.system.api.vo.DebugVo;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.stub.InProcessHttpMockServer;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * TM-16.3 L1 真 MongoDB：脱敏规则 CRUD、软删解绑、分页枚举过滤、系统规则保护及 API Debug 端到端真库脱敏。
 */
@Timeout(60)
@Tag("tm-l1")
@RequiresMongo
class TextEncryptionRuleMongoIT {

    private static final UserDetail TEST_USER = new UserDetail(
            new ObjectId().toHexString(), "tenant-tm163", "tm163-tester", "unused", List.of()
    );

    @Test
    @DisplayName("TM-13-03 数据脱敏/加密规则管理（CRUD、字段持久化、Java 正则替换生效与重名校验）")
    void should_manage_encryption_rule_crud_persistence_regex_and_duplicate_name_check() {
        withMongo("tm163_crud", env -> {
            // 1) 创建自定义规则（传入 CUSTOM 模式与全字段）
            TextEncryptionRuleDto createDto = new TextEncryptionRuleDto();
            createDto.setName("自定义手机号脱敏");
            createDto.setDescription("保留前3后4，中间打码");
            createDto.setRegex("(\\d{3})\\d{4}(\\d{4})");
            createDto.setOutputChar("$1****$2");
            createDto.setOutputType(OutputType.CUSTOM.getCode());
            createDto.setOutputCount(4);

            ResponseMessage<Boolean> createResp = env.ruleController.create(createDto);
            assertEquals(Boolean.TRUE, createResp.getData());

            // 校验真 MongoDB 全字段落库
            Document savedDoc = env.mongo.getCollection("TextEncryptionRule")
                    .find(new Document("name", "自定义手机号脱敏"))
                    .first();
            assertNotNull(savedDoc, "创建后应在 TextEncryptionRule 集合中落库");
            ObjectId savedId = savedDoc.getObjectId("_id");
            assertNotNull(savedId);
            assertEquals("保留前3后4，中间打码", savedDoc.getString("description"));
            assertEquals("(\\d{3})\\d{4}(\\d{4})", savedDoc.getString("regex"));
            assertEquals("$1****$2", savedDoc.getString("outputChar"));
            assertEquals(4, savedDoc.getInteger("outputCount"));
            assertEquals(RuleType.USER.getCode(), savedDoc.getInteger("type"));

            // 缺陷锁定 TM-DEF-03 (create)：TextEncryptionRuleService.create L173 无条件覆写 outputType 为 AUTO(0)
            Integer persistedCreateOutputType = savedDoc.getInteger("outputType");
            assertEquals(OutputType.AUTO.getCode(), persistedCreateOutputType);
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#84/TM-DEF-03",
                    "TextEncryptionRuleService.create L173 无条件将 outputType 覆写为 AUTO(0)，导致 CUSTOM(1) 无法持久化",
                    "expected: <1>",
                    () -> assertEquals(OutputType.CUSTOM.getCode(), persistedCreateOutputType)
            );

            // 2) 重名创建拦截
            TextEncryptionRuleDto dupDto = new TextEncryptionRuleDto();
            dupDto.setName("自定义手机号脱敏");
            dupDto.setRegex("\\d+");
            dupDto.setOutputChar("*");
            BizException dupEx = assertThrows(BizException.class, () -> env.ruleController.create(dupDto));
            assertTrue(String.valueOf(dupEx.getErrorCode()).contains("api.encryption.name.invalid")
                    || String.valueOf(dupEx.getMessage()).contains("api.encryption.name.invalid"));

            // 3) 查询 + Java 正则替换生效
            ResponseMessage<List<TextEncryptionRuleDto>> fetchedResp = env.ruleController.get(savedId.toHexString());
            assertEquals(1, fetchedResp.getData().size());
            TextEncryptionRuleDto persistedRule = fetchedResp.getData().get(0);
            Map<String, Object> sampleRow = new HashMap<>();
            sampleRow.put("phone", "13812345678");
            List<Map<String, Object>> rows = new ArrayList<>(List.of(sampleRow));
            TextEncryptionUtil.map(Map.of("phone", List.of(persistedRule)), rows);
            assertEquals("138****5678", rows.get(0).get("phone"));
            ItAssertions.assertNoSecretLeaked(JSON.toJSONString(rows), "13812345678");

            // 4) 更新规则全字段与重名校验 + 锁定 update 覆写 outputType 为 AUTO 缺陷
            TextEncryptionRuleDto secondDto = new TextEncryptionRuleDto();
            secondDto.setName("第二条自定义规则");
            secondDto.setRegex("\\d+");
            secondDto.setOutputChar("*");
            assertEquals(Boolean.TRUE, env.ruleController.create(secondDto).getData());

            TextEncryptionRuleDto conflictUpdate = new TextEncryptionRuleDto();
            conflictUpdate.setId(savedId);
            conflictUpdate.setName("第二条自定义规则");
            assertThrows(BizException.class, () -> env.ruleController.update(conflictUpdate));

            TextEncryptionRuleDto updateDto = new TextEncryptionRuleDto();
            updateDto.setId(savedId);
            updateDto.setName("自定义手机号脱敏-已更新");
            updateDto.setDescription("更新后描述");
            updateDto.setRegex("(\\d{3})\\d{4}(\\d{4})");
            updateDto.setOutputChar("$1####$2");
            updateDto.setOutputType(OutputType.CUSTOM.getCode());
            updateDto.setOutputCount(6);
            assertEquals(Boolean.TRUE, env.ruleController.update(updateDto).getData());

            Document updatedDoc = env.mongo.getCollection("TextEncryptionRule")
                    .find(new Document("_id", savedId))
                    .first();
            assertNotNull(updatedDoc);
            assertEquals("自定义手机号脱敏-已更新", updatedDoc.getString("name"));
            assertEquals("更新后描述", updatedDoc.getString("description"));
            assertEquals("$1####$2", updatedDoc.getString("outputChar"));
            assertEquals(6, updatedDoc.getInteger("outputCount"));
            Integer persistedUpdateOutputType = updatedDoc.getInteger("outputType");
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#84/TM-DEF-03",
                    "TextEncryptionRuleService.update L202 无条件将 outputType 覆写为 AUTO(0)，导致 CUSTOM(1) 无法持久化",
                    "expected: <1>",
                    () -> assertEquals(OutputType.CUSTOM.getCode(), persistedUpdateOutputType)
            );

            // 5) 缺陷锁定 TM-DEF-04：verifyFormData 未校验 Java 正则语法，非法正则可成功落库
            TextEncryptionRuleDto badRegexDto = new TextEncryptionRuleDto();
            badRegexDto.setName("非法正则规则");
            badRegexDto.setRegex("[unclosed-group(");
            badRegexDto.setOutputChar("*");
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#84/TM-DEF-04",
                    "TextEncryptionRuleService.verifyFormData 未校验 Java 正则语法合法性，非法正则未抛出 BizException",
                    "BizException",
                    () -> assertThrows(BizException.class, () -> env.ruleController.create(badRegexDto))
            );
        });
    }

    @Test
    @DisplayName("TM-16-03-07 软删除解绑与重名复用一致性")
    void should_verify_soft_delete_unbinding_and_name_reuse_consistency() {
        withMongo("tm163_soft_delete", env -> {
            String ruleName = "可删除脱敏规则";
            TextEncryptionRuleDto dto = new TextEncryptionRuleDto();
            dto.setName(ruleName);
            dto.setRegex("(\\d{3})\\d{4}(\\d{4})");
            dto.setOutputChar("$1****$2");
            assertEquals(Boolean.TRUE, env.ruleController.create(dto).getData());

            Document ruleDoc = env.mongo.getCollection("TextEncryptionRule")
                    .find(new Document("name", ruleName))
                    .first();
            assertNotNull(ruleDoc);
            String ruleId = ruleDoc.getObjectId("_id").toHexString();

            // 在真 MongoDB Modules 集合绑定该规则到 API 返回字段
            ObjectId apiId = insertApiModule(env.mongo, List.of(
                    apiField("phone", null, List.of(ruleId))
            ));
            Map<String, List<TextEncryptionRuleDto>> boundBeforeDelete =
                    env.ruleService.getFieldEncryptionRuleByApiId(apiId.toHexString());
            assertEquals(1, boundBeforeDelete.get("phone").size());

            // 调用 batchDelete 软删除并核验 MongoDB deleted=1 与分页不可见
            assertEquals(Boolean.TRUE, env.ruleController.delete(ruleId).getData());
            Document deletedDoc = env.mongo.getCollection("TextEncryptionRule")
                    .find(new Document("_id", new ObjectId(ruleId)))
                    .first();
            assertNotNull(deletedDoc);
            assertEquals(1, deletedDoc.getInteger("deleted"), "batchDelete 应将 deleted 字段置为 1");

            Page<TextEncryptionRuleDto> activePage = env.ruleService.page(new Filter());
            assertTrue(activePage.getItems().stream().noneMatch(r -> ruleId.equals(r.getId().toHexString())),
                    "软删除后的规则不应出现在 page 分页结果中");

            // 缺陷锁定 TM-DEF-01：getById 误查 "delete" 而非 "deleted"，导致软删规则仍被 getById 与 API 解绑链路加载
            List<TextEncryptionRuleDto> fetchedAfterDelete = env.ruleController.get(ruleId).getData();
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#84/TM-DEF-01",
                    "TextEncryptionRuleService.getById L89 误写 Criteria.and(\"delete\").ne(1)（实体字段为 deleted），软删规则仍可被查出",
                    "expected: <true>",
                    () -> assertTrue(fetchedAfterDelete.isEmpty(), "软删除后 getById 应返回空列表")
            );

            Map<String, List<TextEncryptionRuleDto>> boundAfterDelete =
                    env.ruleService.getFieldEncryptionRuleByApiId(apiId.toHexString());
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#84/TM-DEF-01",
                    "因 getById 软删字段名拼错，getFieldEncryptionRuleByApiId 仍加载已软删规则未完成解绑",
                    "expected: <true>",
                    () -> assertTrue(boundAfterDelete.isEmpty(), "软删除后 API 字段绑定应彻底解绑")
            );

            // 缺陷锁定 TM-DEF-13：create 重名检查未排除 deleted=1，导致软删后同名无法重建
            TextEncryptionRuleDto recreateDto = new TextEncryptionRuleDto();
            recreateDto.setName(ruleName);
            recreateDto.setRegex("\\d+");
            recreateDto.setOutputChar("*");
            ItAssertions.expectKnownDefectException(
                    "tapdata/tapdata-baseit#84/TM-DEF-13",
                    "TextEncryptionRuleService.create L175 重名查询未排除 deleted=1，软删后无法复用同名创建规则",
                    BizException.class,
                    ruleName,
                    () -> env.ruleController.create(recreateDto)
            );
        });
    }

    @Test
    @DisplayName("TM-16-03-08 规则分页过滤枚举编码与系统规则保护边界")
    void should_verify_page_filter_enum_code_total_accuracy_and_system_rule_protection() {
        withMongo("tm163_page_and_system", env -> {
            // 写入 2 条 SYSTEM(999) + 1 条 USER(0) 混合数据
            ObjectId sysId1 = insertSystemRule(env.mongo, "系统手机号规则", "system.phone.chinese.mainland", 9990);
            insertSystemRule(env.mongo, "系统银行卡规则", "system.bank.card.number", 9970);

            TextEncryptionRuleDto userRule = new TextEncryptionRuleDto();
            userRule.setName("UniqueCustomRuleAlpha");
            userRule.setRegex("\\d+");
            userRule.setOutputChar("*");
            assertEquals(Boolean.TRUE, env.ruleController.create(userRule).getData());

            // 无过滤条件时 3 条均可正常查出
            Page<TextEncryptionRuleDto> allPage = env.ruleService.page(new Filter());
            assertEquals(3L, allPage.getTotal());
            assertEquals(3, allPage.getItems().size());

            // 缺陷锁定 TM-DEF-02：page L121 将 RuleType 枚举直接传入 criteria.and("type").is(e) 而非 e.getCode()
            Filter typeFilter = new Filter();
            Where typeWhere = new Where();
            typeWhere.put("type", RuleType.USER.getCode());
            typeFilter.setWhere(typeWhere);
            Page<TextEncryptionRuleDto> userOnlyPage = env.ruleService.page(typeFilter);
            assertEquals(0, userOnlyPage.getItems().size());
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#84/TM-DEF-02",
                    "TextEncryptionRuleService.page L121 传入 RuleType 枚举对象而非 int code，导致按 type 过滤查询为空",
                    "expected: <1>",
                    () -> assertEquals(1, userOnlyPage.getItems().size())
            );

            // 缺陷锁定 TM-DEF-14：page L123 count 早于 L135-L141 SYSTEM 规则内存过滤，导致 total 失真（items=1 但 total=3）
            Filter nameFilter = new Filter();
            Where nameWhere = new Where();
            nameWhere.put("name", "UniqueCustomRuleAlpha");
            nameFilter.setWhere(nameWhere);
            Page<TextEncryptionRuleDto> nameFilteredPage = env.ruleService.page(nameFilter);
            assertEquals(1, nameFilteredPage.getItems().size());
            assertEquals(3L, nameFilteredPage.getTotal());
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#84/TM-DEF-14",
                    "TextEncryptionRuleService.page 先 count 再在内存中过滤 SYSTEM 规则，导致分页 total 与实际匹配数失真",
                    "expected: <1>",
                    () -> assertEquals(1L, nameFilteredPage.getTotal())
            );

            // 验证 batchDelete 对 SYSTEM 规则的保护有效（deleted 不应被置为 1）
            env.ruleController.delete(sysId1.toHexString());
            Document sysAfterDelete = env.mongo.getCollection("TextEncryptionRule")
                    .find(new Document("_id", sysId1))
                    .first();
            assertNotNull(sysAfterDelete);
            assertFalse(Integer.valueOf(1).equals(sysAfterDelete.getInteger("deleted")),
                    "batchDelete 不应软删除 SYSTEM(999) 系统规则");

            // 缺陷锁定 TM-DEF-15：update L192 未校验 type != SYSTEM，且 L201 将系统规则覆写降级为 USER(0)
            TextEncryptionRuleDto tamperSystem = new TextEncryptionRuleDto();
            tamperSystem.setId(sysId1);
            tamperSystem.setName("被篡改的系统规则");
            tamperSystem.setRegex(".*");
            tamperSystem.setOutputChar("#");
            env.ruleController.update(tamperSystem);

            Document sysAfterUpdate = env.mongo.getCollection("TextEncryptionRule")
                    .find(new Document("_id", sysId1))
                    .first();
            assertNotNull(sysAfterUpdate);
            Integer actualTypeAfterUpdate = sysAfterUpdate.getInteger("type");
            String actualNameAfterUpdate = sysAfterUpdate.getString("name");
            assertEquals(RuleType.USER.getCode(), actualTypeAfterUpdate);
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#84/TM-DEF-15",
                    "TextEncryptionRuleService.update 缺少 SYSTEM(999) 规则保护，允许篡改并将 type 降级为 USER(0)",
                    "expected: <999>",
                    () -> {
                        assertEquals(RuleType.SYSTEM.getCode(), actualTypeAfterUpdate);
                        assertEquals("系统手机号规则", actualNameAfterUpdate);
                    }
            );
        });
    }

    @Test
    @DisplayName("TM-16-03-09 API 字段规则绑定别名映射与 ApiDebugController 端到端真库脱敏")
    void should_resolve_field_alias_rules_from_mongo_and_desensitize_end_to_end_via_api_debug() throws Exception {
        withMongo("tm163_e2e_debug", env -> {
            // 在真实 MongoDB 预置两条脱敏规则
            TextEncryptionRuleDto phoneRule = new TextEncryptionRuleDto();
            phoneRule.setName("E2E手机号脱敏");
            phoneRule.setRegex("(\\d{3})\\d{4}(\\d{4})");
            phoneRule.setOutputChar("$1****$2");
            assertEquals(Boolean.TRUE, env.ruleController.create(phoneRule).getData());

            TextEncryptionRuleDto emailRule = new TextEncryptionRuleDto();
            emailRule.setName("E2E邮箱脱敏");
            emailRule.setRegex("([A-Za-z0-9._%+-]{2})[A-Za-z0-9._%+-]*(@[A-Za-z0-9.-]+\\.[A-Za-z]{2,})");
            emailRule.setOutputChar("$1****$2");
            assertEquals(Boolean.TRUE, env.ruleController.create(emailRule).getData());

            String phoneRuleId = env.mongo.getCollection("TextEncryptionRule")
                    .find(new Document("name", "E2E手机号脱敏")).first().getObjectId("_id").toHexString();
            String emailRuleId = env.mongo.getCollection("TextEncryptionRule")
                    .find(new Document("name", "E2E邮箱脱敏")).first().getObjectId("_id").toHexString();

            // 预置真实 Modules 文档：user.phone 带 fieldAlias="mobile"，contact 绑定双规则串行
            ObjectId apiId = insertApiModule(env.mongo, List.of(
                    apiField("user.phone", "mobile", List.of(phoneRuleId)),
                    apiField("contact", null, List.of(phoneRuleId, emailRuleId))
            ));

            // 1) 校验 getFieldEncryptionRuleByApiId 别名替换与多规则组装
            Map<String, List<TextEncryptionRuleDto>> resolved =
                    env.ruleService.getFieldEncryptionRuleByApiId(apiId.toHexString());
            assertTrue(resolved.containsKey("user.mobile"), "带别名的嵌套字段应映射为 user.mobile");
            assertFalse(resolved.containsKey("user.phone"), "映射别名后不应再保留原始字段名 user.phone");
            assertEquals(1, resolved.get("user.mobile").size());
            assertEquals(2, resolved.get("contact").size());

            // 2) 贯通 ApiDebugController + InProcessHttpMockServer 完成端到端脱敏
            String secretMobile = "13987654321";
            String secretContactPhone = "13812345678";
            String secretContactEmail = "bob@tapdata.io";

            try (InProcessHttpMockServer server = InProcessHttpMockServer.startHttp()) {
                server.whenGet("/v1/customer", InProcessHttpMockServer.ResponseSpec.json(
                        200,
                        "{\"data\":[{\"user\":{\"mobile\":\"" + secretMobile + "\"},"
                                + "\"contact\":\"tel:" + secretContactPhone + " mail:" + secretContactEmail + "\"}],"
                                + "\"count\":1}"
                ));

                DebugDto debugDto = new DebugDto();
                debugDto.setApiId(apiId.toHexString());
                debugDto.setMethod("GET");
                debugDto.setUrl(server.url("/v1/customer"));

                ResponseMessage<DebugVo> resp = env.debugController.debug(debugDto);
                assertNotNull(resp.getData());
                assertEquals(200, resp.getData().getHttpCode());
                Map<String, Object> firstRow = resp.getData().getData().get(0);
                @SuppressWarnings("unchecked")
                Map<String, Object> userMap = (Map<String, Object>) firstRow.get("user");
                assertEquals("139****4321", userMap.get("mobile"));
                assertEquals("tel:138****5678 mail:bo****@tapdata.io", firstRow.get("contact"));
                ItAssertions.assertNoSecretLeaked(
                        JSON.toJSONString(resp.getData()),
                        secretMobile, secretContactPhone, secretContactEmail
                );
            }
        });
    }

    private static ObjectId insertSystemRule(MongoTemplate mongo, String name, String langCode, int sort) {
        TextEncryptionRuleEntity entity = new TextEncryptionRuleEntity();
        entity.setId(new ObjectId());
        entity.setName(name);
        entity.setDescription("desc-" + name);
        entity.setRegex("(\\d{3})\\d{4}(\\d{4})");
        entity.setOutputChar("$1****$2");
        entity.setOutputType(OutputType.AUTO.getCode());
        entity.setOutputCount(1);
        entity.setType(RuleType.SYSTEM.getCode());
        entity.setNameLangCode(langCode);
        entity.setDescriptionLangCode("system.description." + langCode);
        entity.setSort(sort);
        mongo.insert(entity);
        return entity.getId();
    }

    private static ObjectId insertApiModule(MongoTemplate mongo, List<Field> fields) {
        Path path = new Path();
        path.setName("default");
        path.setMethod("GET");
        path.setPath("/v1/customer");
        path.setFields(fields);

        ModulesEntity module = new ModulesEntity();
        module.setId(new ObjectId());
        module.setName("tm163-api-module");
        module.setStatus("active");
        module.setPaths(List.of(path));
        mongo.insert(module);
        return module.getId();
    }

    private static Field apiField(String fieldName, String fieldAlias, List<String> ruleIds) {
        Field field = new Field();
        field.setFieldName(fieldName);
        field.setFieldAlias(fieldAlias);
        field.setTextEncryptionRuleIds(ruleIds);
        return field;
    }

    @FunctionalInterface
    private interface MongoTestAction {
        void run(TestEnv env) throws Exception;
    }

    private static void withMongo(String dbPrefix, MongoTestAction action) {
        String uri = MongoTestGate.requireMongoUri();
        String database = MongoTestGate.resolveDatabaseName(uri, dbPrefix);
        try (MongoClient client = MongoClients.create(uri)) {
            MongoTemplate mongo = new MongoTemplate(client, database);
            Object previousPermissionHelper = ReflectionTestUtils.getField(DataPermissionHelper.class, "iDataPermissionHelper");
            ReflectionTestUtils.setField(DataPermissionHelper.class, "iDataPermissionHelper", mock(IDataPermissionHelper.class));
            try {
                TextEncryptionRuleRepository ruleRepository = new TextEncryptionRuleRepository(mongo);
                ModulesRepository modulesRepository = new ModulesRepository(mongo);
                ModulesService modulesService = new ModulesService(modulesRepository);

                TextEncryptionRuleService ruleService = new TextEncryptionRuleService();
                ruleService.setRepository(ruleRepository);
                ruleService.setModulesService(modulesService);

                TextEncryptionRuleController ruleController = new TextEncryptionRuleController() {
                    @Override
                    public UserDetail getLoginUser() {
                        return TEST_USER;
                    }
                };
                ReflectionTestUtils.setField(ruleController, "textEncryptionRuleService", ruleService);

                ApiDebugController debugController = new ApiDebugController();
                ReflectionTestUtils.setField(debugController, "ruleService", ruleService);

                action.run(new TestEnv(mongo, ruleService, ruleController, debugController));
            } catch (RuntimeException e) {
                throw e;
            } catch (Exception e) {
                throw new RuntimeException(e);
            } finally {
                ReflectionTestUtils.setField(DataPermissionHelper.class, "iDataPermissionHelper", previousPermissionHelper);
                MongoTestGate.cleanupDatabase(client, uri, database);
            }
        }
    }

    private record TestEnv(
            MongoTemplate mongo,
            TextEncryptionRuleService ruleService,
            TextEncryptionRuleController ruleController,
            ApiDebugController debugController
    ) {
    }
}
