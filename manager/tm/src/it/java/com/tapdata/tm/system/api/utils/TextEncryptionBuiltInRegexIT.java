package com.tapdata.tm.system.api.utils;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.tapdata.tm.system.api.dto.TextEncryptionRuleDto;
import com.tapdata.tm.system.api.enums.OutputType;
import com.tapdata.tm.system.api.enums.RuleType;
import io.tapdata.testsupport.util.ItAssertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TM-16.3 L1-lite：内置 20 条脱敏规则（{@code init/idaas/4.0-2.json}）加载、正则替换与配置完整性校验。
 */
@Timeout(30)
@Tag("tm-l1-lite")
class TextEncryptionBuiltInRegexIT {

    private static List<JSONObject> rawRules;
    private static Map<String, TextEncryptionRuleDto> ruleByName;

    @BeforeAll
    static void loadBuiltInRules() throws IOException {
        String jsonText = readBuiltInRuleJson();
        JSONArray root = JSON.parseArray(jsonText);
        assertNotNull(root, "4.0-2.json 应解析为非空 JSON 数组");

        rawRules = new ArrayList<>();
        ruleByName = new LinkedHashMap<>();
        for (int i = 0; i < root.size(); i++) {
            JSONObject block = root.getJSONObject(i);
            if ("TextEncryptionRule".equals(block.getString("insert"))) {
                JSONArray docs = block.getJSONArray("documents");
                assertNotNull(docs, "TextEncryptionRule documents 不能为空");
                for (int j = 0; j < docs.size(); j++) {
                    JSONObject doc = docs.getJSONObject(j);
                    rawRules.add(doc);
                    TextEncryptionRuleDto dto = toDto(doc);
                    ruleByName.put(dto.getName(), dto);
                }
            }
        }
    }

    @Test
    @DisplayName("TM-16-03-01 内置规则加载与通讯证件类正则校验")
    void should_load_all_20_builtin_rules_and_mask_telecom_and_identity_documents() {
        assertEquals(20, rawRules.size(), "4.0-2.json 应包含全部 20 条内置脱敏规则");
        for (JSONObject doc : rawRules) {
            assertFalse(isBlank(doc.getString("name")), "内置规则 name 不能为空");
            assertFalse(isBlank(doc.getString("regex")), "内置规则 regex 不能为空");
            assertFalse(isBlank(doc.getString("outputChar")), "内置规则 outputChar 不能为空");
            assertEquals(RuleType.SYSTEM.getCode(), doc.getInteger("type"),
                    "内置规则 type 必须为 SYSTEM(999): " + doc.getString("name"));
        }

        // 手机号（中国大陆 / 香港）与香港固话
        String mainlandPhone = "13812345678";
        String maskedMainlandPhone = applyRule("手机号（中国大陆）", mainlandPhone);
        assertEquals("138****5678", maskedMainlandPhone);
        ItAssertions.assertNoSecretLeaked(maskedMainlandPhone, mainlandPhone);

        String hkPhone = "91234567";
        String maskedHkPhone = applyRule("手机号（中国香港）", hkPhone);
        assertEquals("91****67", maskedHkPhone);
        ItAssertions.assertNoSecretLeaked(maskedHkPhone, hkPhone);

        String hkLandline = "23456789";
        String maskedHkLandline = applyRule("香港电话（固话/手机）", hkLandline);
        assertEquals("234***89", maskedHkLandline);
        ItAssertions.assertNoSecretLeaked(maskedHkLandline, hkLandline);

        // 大陆身份证（正向 18 位数字与大写 X）
        String idCardUpperX = "11010519900101123X";
        String maskedIdUpperX = applyRule("身份证号码（中国大陆）", idCardUpperX);
        assertEquals("110105********123X", maskedIdUpperX);
        ItAssertions.assertNoSecretLeaked(maskedIdUpperX, idCardUpperX);

        String idCardDigit = "110105199001011234";
        assertEquals("110105********1234", applyRule("身份证号码（中国大陆）", idCardDigit));

        // 4 类护照号
        assertEquals("E12****78", applyRule("护照号（中国大陆）- 普通护照（因私护照）", "E12345678"));
        assertEquals("S12****78", applyRule("护照号（中国大陆）- 公务护照", "S12345678"));
        assertEquals("H123****890", applyRule("护照号（中国大陆）- 港澳回乡证", "H1234567890"));
        assertEquals("K*****78", applyRule("护照号码（香港/英国）", "K12345678"));

        // 缺陷锁定 TM-DEF-05：4.0-2.json L70 身份证正则字符类 [\d{1}|X] 含字面量且漏匹配小写 x
        String idCardLowerX = "11010519900101123x";
        String actualLowerX = applyRule("身份证号码（中国大陆）", idCardLowerX);
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#84/TM-DEF-05",
                "身份证正则字符类 [\\d{1}|X] 未匹配小写 x 校验位且误含字面量字符",
                "110105********123x",
                () -> assertEquals("110105********123x", actualLowerX)
        );
        String bogusPipeId = "11010519900101123|";
        String actualBogusPipe = applyRule("身份证号码（中国大陆）", bogusPipeId);
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#84/TM-DEF-05",
                "身份证正则字符类 [\\d{1}|X] 将非法尾字符 '|' 误判为合法身份证号并脱敏",
                bogusPipeId,
                () -> assertEquals(bogusPipeId, actualBogusPipe)
        );
    }

    @Test
    @DisplayName("TM-16-03-02 内置金融网络与标识类正则校验")
    void should_mask_financial_network_and_identifier_patterns() {
        String bankCard = "6222021234567890123";
        String maskedBankCard = applyRule("银行卡号", bankCard);
        assertEquals("622202****0123", maskedBankCard);
        ItAssertions.assertNoSecretLeaked(maskedBankCard, bankCard);

        String creditCard = "4532123456789012";
        String maskedCreditCard = applyRule("信用卡号/银行卡号", creditCard);
        assertEquals("4532****9012", maskedCreditCard);
        ItAssertions.assertNoSecretLeaked(maskedCreditCard, creditCard);

        assertEquals("00:**:**:**:**:5E", applyRule("MAC地址", "00:1A:2B:3C:4D:5E"));
        assertEquals("AA:**:**:**:**:FF", applyRule("MAC地址", "AA-BB-CC-DD-EE-FF"));

        String normalEmail = "alice@tapdata.io";
        String maskedEmail = applyRule("邮箱地址", normalEmail);
        assertEquals("al****@tapdata.io", maskedEmail);
        ItAssertions.assertNoSecretLeaked(maskedEmail, normalEmail);

        // 缺陷锁定 TM-DEF-06：IPv4 描述要求保留前两段后两段替换为 *.*，但 outputChar 为 $1.**.**.$4
        String ipv4 = "192.168.10.25";
        String actualIpv4 = applyRule("IP地址（IPv4）", ipv4);
        assertEquals("192.**.**.25", actualIpv4);
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#84/TM-DEF-06",
                "IPv4 outputChar 为 $1.**.**.$4，与描述“保留前两段，后两段替换为*.*”不符",
                "192.168.*.*",
                () -> assertEquals("192.168.*.*", actualIpv4)
        );

        // 缺陷锁定 TM-DEF-07：邮箱正则 (.{2}).*(@)(.*) 无法匹配单字符前缀邮箱导致明文泄露
        String singleCharEmail = "a@tapdata.io";
        String actualSingleCharEmail = applyRule("邮箱地址", singleCharEmail);
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#84/TM-DEF-07",
                "邮箱正则要求前缀至少 2 字符，单字符前缀邮箱 a@tapdata.io 未脱敏直接泄露明文",
                "检测到明文凭据泄露",
                () -> ItAssertions.assertNoSecretLeaked(actualSingleCharEmail, singleCharEmail)
        );
    }

    @Test
    @DisplayName("TM-16-03-03 内置车牌号生日与 HKID 姓名边界校验")
    void should_verify_car_plate_birthday_hkid_name_and_mrn_boundaries() {
        // HKID 正向（单字母 + 数字校验码）
        String hkid = "A123456(7)";
        String maskedHkid = applyRule("香港身份证（HKID）", hkid);
        assertEquals("A123***(7)", maskedHkid);
        ItAssertions.assertNoSecretLeaked(maskedHkid, hkid);

        // 中文姓名与中英文姓名正向
        assertEquals("张*", applyRule("姓名（中文）", "张三丰"));
        assertEquals("陳*", applyRule("姓名（中英文）", "陳大文"));
        assertEquals("A*", applyRule("姓名（中英文）", "Alice"));

        // 香港医院病历号（MRN）与住址正向
        String mrn = "P12345678";
        String maskedMrn = applyRule("香港医院病历号（MRN）", mrn);
        assertEquals("P12****78", maskedMrn);
        ItAssertions.assertNoSecretLeaked(maskedMrn, mrn);
        assertEquals("*", applyRule("住址", "北京市朝阳区建国路88号"));

        // 缺陷锁定 TM-DEF-08：车牌号 outputChar 误写为字面量 "S1****" 而非 "$1****"
        String actualPlate = applyRule("车牌号（中国大陆）", "粤B1234");
        assertEquals("S1****", actualPlate);
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#84/TM-DEF-08",
                "车牌号（中国大陆）outputChar 误写为字面量 S1**** 而非分组引用 $1****",
                "粤B****",
                () -> assertEquals("粤B****", actualPlate)
        );

        // 缺陷锁定 TM-DEF-09：生日日期 outputChar 误引用 $2 导致 2000-01-01 被替换为 2**00-**-**
        String actualBirthday = applyRule("生日日期", "2000-01-01");
        assertEquals("2**00-**-**", actualBirthday);
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#84/TM-DEF-09",
                "生日日期 outputChar 为 $1**$2-**-**（应引用 $3），导致 2000-01-01 误替换为 2**00-**-**",
                "2**0-**-**",
                () -> assertEquals("2**0-**-**", actualBirthday)
        );
    }

    @Test
    @DisplayName("TM-16-03-04 内置规则多语言键唯一性与排序配置完整性")
    void should_verify_builtin_rule_i18n_keys_uniqueness_and_sort_integrity() {
        assertEquals(20, rawRules.size());

        Set<String> nameLangCodes = new HashSet<>();
        Set<String> descLangCodes = new HashSet<>();
        for (JSONObject doc : rawRules) {
            String name = doc.getString("name");
            String nameLangCode = doc.getString("nameLangCode");
            String descLangCode = doc.getString("descriptionLangCode");
            Integer sort = doc.getInteger("sort");
            Integer outputType = doc.getInteger("outputType");
            Integer outputCount = doc.getInteger("outputCount");
            String regex = doc.getString("regex");

            assertFalse(isBlank(nameLangCode), "nameLangCode 不能为空: " + name);
            assertFalse(isBlank(descLangCode), "descriptionLangCode 不能为空: " + name);
            assertNotNull(sort, "sort 不能为空: " + name);
            assertTrue(sort > 0, "sort 必须为正整数: " + name);
            assertEquals(OutputType.AUTO.getCode(), outputType, "内置规则 outputType 应为 AUTO(0): " + name);
            assertNotNull(outputCount, "outputCount 不能为空: " + name);
            assertTrue(outputCount >= 1, "outputCount 应 >= 1: " + name);
            assertNotNull(Pattern.compile(regex), "内置正则必须可合法编译: " + name);

            nameLangCodes.add(nameLangCode);
            descLangCodes.add(descLangCode);
        }

        // 缺陷锁定 TM-DEF-10：住址规则复制粘贴了香港/英国护照的 nameLangCode 与 descriptionLangCode
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#84/TM-DEF-10",
                "4.0-2.json 中“住址”规则复用“护照号码（香港/英国）”的 nameLangCode/descriptionLangCode，唯一键不足 20 个",
                "expected: <20>",
                () -> {
                    assertEquals(rawRules.size(), nameLangCodes.size(), "20 条内置规则的 nameLangCode 必须唯一");
                    assertEquals(rawRules.size(), descLangCodes.size(), "20 条内置规则的 descriptionLangCode 必须唯一");
                }
        );
    }

    private static String applyRule(String ruleName, String input) {
        TextEncryptionRuleDto rule = ruleByName.get(ruleName);
        assertNotNull(rule, "未在 4.0-2.json 中找到内置规则: " + ruleName);
        Map<String, Object> row = new HashMap<>();
        row.put("val", input);
        List<Map<String, Object>> data = new ArrayList<>();
        data.add(row);
        TextEncryptionUtil.map(Map.of("val", List.of(rule)), data);
        return String.valueOf(data.get(0).get("val"));
    }

    private static TextEncryptionRuleDto toDto(JSONObject doc) {
        TextEncryptionRuleDto dto = new TextEncryptionRuleDto();
        dto.setName(doc.getString("name"));
        dto.setDescription(doc.getString("description"));
        dto.setRegex(doc.getString("regex"));
        dto.setOutputChar(doc.getString("outputChar"));
        dto.setOutputType(doc.getInteger("outputType"));
        dto.setOutputCount(doc.getInteger("outputCount"));
        dto.setType(doc.getInteger("type"));
        return dto;
    }

    private static String readBuiltInRuleJson() throws IOException {
        try (InputStream is = TextEncryptionBuiltInRegexIT.class.getResourceAsStream("/init/idaas/4.0-2.json")) {
            if (is != null) {
                return new String(is.readAllBytes(), StandardCharsets.UTF_8);
            }
        }
        Path local = Path.of("src/main/resources/init/idaas/4.0-2.json");
        if (!Files.exists(local)) {
            local = Path.of("manager/tm/src/main/resources/init/idaas/4.0-2.json");
        }
        return Files.readString(local, StandardCharsets.UTF_8);
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
