package com.tapdata.tm.system.api.controller;

import com.alibaba.fastjson.JSON;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.system.api.dto.DebugDto;
import com.tapdata.tm.system.api.dto.TextEncryptionRuleDto;
import com.tapdata.tm.system.api.enums.OutputType;
import com.tapdata.tm.system.api.service.TextEncryptionRuleService;
import com.tapdata.tm.system.api.utils.TextEncryptionUtil;
import com.tapdata.tm.system.api.vo.DebugVo;
import io.tapdata.testsupport.stub.InProcessHttpMockServer;
import io.tapdata.testsupport.util.ItAssertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * TM-16.3 L1-lite：{@link TextEncryptionUtil} 复杂嵌套结构脱敏边界与 {@link ApiDebugController} 异步调试脱敏链路。
 */
@Timeout(30)
@Tag("tm-l1-lite")
class ApiDebugDesensitizationIT {

    @Test
    @DisplayName("TM-16-03-05 TextEncryptionUtil 嵌套结构与多规则串行脱敏边界")
    void should_desensitize_nested_structures_multi_rule_chains_and_lock_util_defects() {
        TextEncryptionRuleDto phoneAutoRule = rule("phone-auto", "(\\d{3})\\d{4}(\\d{4})", "$1****$2", OutputType.AUTO.getCode(), 1);
        TextEncryptionRuleDto emailAutoRule = rule("email-auto", "(.{2}).*(@)(.*)", "$1****$2$3", OutputType.AUTO.getCode(), 1);
        TextEncryptionRuleDto customMaskRule = rule("secret-custom", "[A-Za-z0-9]+", "#", OutputType.CUSTOM.getCode(), 4);

        // 构造嵌套 Map、List、Object[] 与多规则串行替换字段
        String secretPhone = "13812345678";
        String secretEmail = "alice@tapdata.io";
        String secretToken = "TOK998877";

        Map<String, Object> profile = new HashMap<>();
        profile.put("phone", secretPhone);
        profile.put("tags", new Object[]{secretPhone, "plain"});

        Map<String, Object> user = new HashMap<>();
        user.put("profile", profile);

        Map<String, Object> item1 = new HashMap<>();
        item1.put("secret", secretToken);
        Map<String, Object> item2 = new HashMap<>();
        item2.put("secret", "ABC123");

        Map<String, Object> row = new HashMap<>();
        row.put("user", user);
        row.put("items", new ArrayList<>(List.of(item1, item2)));
        row.put("combined", "phone=" + secretPhone + ",email=" + secretEmail);

        Map<String, List<TextEncryptionRuleDto>> config = Map.of(
                "user.profile.phone", List.of(phoneAutoRule),
                "user.profile.tags", List.of(phoneAutoRule),
                "items.secret", List.of(customMaskRule),
                "combined", List.of(phoneAutoRule, emailAutoRule)
        );

        List<Map<String, Object>> payload = new ArrayList<>();
        payload.add(row);
        TextEncryptionUtil.map(config, payload);

        assertEquals("138****5678", profile.get("phone"));
        Object[] maskedTags = (Object[]) profile.get("tags");
        assertEquals("138****5678", maskedTags[0]);
        assertEquals("plain", maskedTags[1]);
        assertEquals("####", item1.get("secret"));
        assertEquals("####", item2.get("secret"));
        assertEquals("ph****@tapdata.io", row.get("combined"));
        ItAssertions.assertNoSecretLeaked(JSON.toJSONString(payload), secretPhone, secretEmail, secretToken);

        // 缺陷锁定 TAP-14113 (1/3)：outputType 为 null 或 AUTO 模式下 outputChar 为 null 时未判空抛出 NPE
        TextEncryptionRuleDto nullOutputTypeRule = rule("null-type", "\\d+", "*", null, 1);
        List<Map<String, Object>> nullTypeData = mutableRow("v", "12345");
        ItAssertions.expectKnownDefectException(
                "tapdata/tapdata-baseit#84/TAP-14113",
                "TextEncryptionUtil.replace 调用 OutputType.by(rule.getOutputType()) 未判空导致 NullPointerException",
                NullPointerException.class,
                null,
                () -> TextEncryptionUtil.map(Map.of("v", List.of(nullOutputTypeRule)), nullTypeData)
        );

        TextEncryptionRuleDto nullOutputCharRule = rule("null-char", "\\d+", null, OutputType.AUTO.getCode(), 1);
        List<Map<String, Object>> nullCharData = mutableRow("v", "12345");
        ItAssertions.expectKnownDefectException(
                "tapdata/tapdata-baseit#84/TAP-14113",
                "TextEncryptionUtil.replace 在 AUTO 模式下未校验 outputChar 判空导致 NullPointerException",
                NullPointerException.class,
                null,
                () -> TextEncryptionUtil.map(Map.of("v", List.of(nullOutputCharRule)), nullCharData)
        );

        // 缺陷锁定 TAP-14113 (2/3)：原始类型数组（int[]）强转 (Object[]) 抛出 ClassCastException
        List<Map<String, Object>> primitiveArrayData = mutableRow("nums", new int[]{101, 202});
        ItAssertions.expectKnownDefectException(
                "tapdata/tapdata-baseit#84/TAP-14113",
                "TextEncryptionUtil.mapFieldValue 对原始类型数组强转 (Object[]) 抛出 ClassCastException",
                ClassCastException.class,
                "cannot be cast",
                () -> TextEncryptionUtil.map(Map.of("nums", List.of(phoneAutoRule)), primitiveArrayData)
        );

        // 缺陷锁定 TAP-14113 (3/3)：超长 BigInteger 经 Long.parseLong 还原溢出回退为 String
        BigInteger hugeNumber = new BigInteger("9999999999999999999999999999");
        TextEncryptionRuleDto digitKeepingRule = rule("keep-digits", "^99", "88", OutputType.AUTO.getCode(), 1);
        List<Map<String, Object>> bigIntData = mutableRow("big", hugeNumber);
        TextEncryptionUtil.map(Map.of("big", List.of(digitKeepingRule)), bigIntData);
        Object maskedBigInt = bigIntData.get(0).get("big");
        assertEquals("8899999999999999999999999999", String.valueOf(maskedBigInt));
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#84/TAP-14113",
                "TextEncryptionUtil.tryBackNumber 使用 Long.parseLong 还原 BigInteger 在超长整数时溢出回退为 String",
                "BigInteger",
                () -> assertInstanceOf(BigInteger.class, maskedBigInt)
        );
    }

    @Test
    @DisplayName("TM-16-03-06 ApiDebugController 异步调试脱敏与异常响应路径")
    void should_desensitize_async_api_debug_responses_and_handle_error_paths() throws Exception {
        TextEncryptionRuleDto phoneRule = rule("phone", "(\\d{3})\\d{4}(\\d{4})", "$1****$2", OutputType.AUTO.getCode(), 1);
        TextEncryptionRuleDto cardRule = rule("card", "(\\d{6})\\d+(\\d{4})", "$1****$2", OutputType.AUTO.getCode(), 1);

        TextEncryptionRuleService ruleService = mock(TextEncryptionRuleService.class);
        when(ruleService.getFieldEncryptionRuleByApiId("api-get")).thenReturn(Map.of("phone", List.of(phoneRule)));
        when(ruleService.getFieldEncryptionRuleByApiId("api-post")).thenReturn(Map.of("card", List.of(cardRule)));
        when(ruleService.getFieldEncryptionRuleByApiId("api-html")).thenReturn(Map.of());
        when(ruleService.getFieldEncryptionRuleByApiId("api-bad-method")).thenReturn(Map.of());

        ApiDebugController controller = new ApiDebugController();
        ReflectionTestUtils.setField(controller, "ruleService", ruleService);

        String secretPhone = "13911112222";
        String secretCard = "6222021234567890123";

        try (InProcessHttpMockServer server = InProcessHttpMockServer.startHttp()) {
            server.whenGet("/v1/users", InProcessHttpMockServer.ResponseSpec.json(
                    200,
                    "{\"data\":[{\"phone\":\"" + secretPhone + "\",\"city\":\"SZ\"}],\"count\":1}"
            ));
            server.whenPost("/v1/orders", InProcessHttpMockServer.ResponseSpec.json(
                    201,
                    "{\"data\":[{\"card\":\"" + secretCard + "\"}],\"count\":1}"
            ));
            server.whenGet("/v1/html", InProcessHttpMockServer.ResponseSpec.text(
                    200,
                    "<html><body>gateway error</body></html>"
            ));

            // 1) GET 异步请求 + 上游 200 透传 + 字段脱敏
            DebugDto getDto = new DebugDto();
            getDto.setApiId("api-get");
            getDto.setMethod("GET");
            getDto.setUrl(server.url("/v1/users"));
            getDto.setHeaders(Map.of("X-Debug-Trace", "tm163-get"));

            ResponseMessage<DebugVo> getResp = controller.debug(getDto);
            assertNotNull(getResp.getData());
            assertEquals(200, getResp.getData().getHttpCode());
            assertEquals("139****2222", getResp.getData().getData().get(0).get("phone"));
            assertEquals("SZ", getResp.getData().getData().get(0).get("city"));
            ItAssertions.assertNoSecretLeaked(JSON.toJSONString(getResp.getData()), secretPhone);

            // 2) POST 异步请求 + 上游 201 透传 + 请求体透传 + 字段脱敏
            DebugDto postDto = new DebugDto();
            postDto.setApiId("api-post");
            postDto.setMethod("POST");
            postDto.setUrl(server.url("/v1/orders"));
            postDto.setBody(Map.of("orderId", "ORD-1001"));
            postDto.setHeaders(Map.of("Content-Type", "application/json"));

            ResponseMessage<DebugVo> postResp = controller.debug(postDto);
            assertNotNull(postResp.getData());
            assertEquals(201, postResp.getData().getHttpCode());
            assertEquals("622202****0123", postResp.getData().getData().get(0).get("card"));
            ItAssertions.assertNoSecretLeaked(JSON.toJSONString(postResp.getData()), secretCard);
            List<InProcessHttpMockServer.RecordedRequest> postRequests = server.requestsForPath("/v1/orders");
            assertEquals(1, postRequests.size());
            assertTrue(postRequests.get(0).body().contains("ORD-1001"));

            // 3) 非 JSON 响应降级路径：保留上游 httpCode 并填充 error 描述
            DebugDto htmlDto = new DebugDto();
            htmlDto.setApiId("api-html");
            htmlDto.setMethod("GET");
            htmlDto.setUrl(server.url("/v1/html"));

            ResponseMessage<DebugVo> htmlResp = controller.debug(htmlDto);
            assertNotNull(htmlResp.getData());
            assertEquals(200, htmlResp.getData().getHttpCode());
            assertNotNull(htmlResp.getData().getError());
            assertTrue(String.valueOf(htmlResp.getData().getError().get("message")).contains("Invalid data:"));

            // 4) 不支持 HTTP 方法报错：锁定异常路径 httpCode 被无条件覆写为 500 缺陷 TAP-14114
            DebugDto deleteDto = new DebugDto();
            deleteDto.setApiId("api-bad-method");
            deleteDto.setMethod("DELETE");
            deleteDto.setUrl(server.url("/v1/users"));

            ResponseMessage<DebugVo> deleteResp = controller.debug(deleteDto);
            assertNotNull(deleteResp.getData());
            assertNotNull(deleteResp.getData().getError());
            assertEquals(500, deleteResp.getData().getHttpCode());
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#84/TAP-14114",
                    "ApiDebugController 对不支持的 HTTP 方法（DELETE）未返回 400/405，反在异常路径被 500 覆写 httpCode",
                    "400/405",
                    () -> {
                        Integer code = deleteResp.getData().getHttpCode();
                        assertTrue(code != null && (code == 400 || code == 405),
                                "不支持的 HTTP 方法应返回 400/405，实际为: " + code);
                    }
            );
        }
    }

    private static TextEncryptionRuleDto rule(String name, String regex, String outputChar, Integer outputType, Integer outputCount) {
        TextEncryptionRuleDto dto = new TextEncryptionRuleDto();
        dto.setName(name);
        dto.setRegex(regex);
        dto.setOutputChar(outputChar);
        dto.setOutputType(outputType);
        dto.setOutputCount(outputCount);
        return dto;
    }

    private static List<Map<String, Object>> mutableRow(String key, Object value) {
        Map<String, Object> row = new HashMap<>();
        row.put(key, value);
        List<Map<String, Object>> list = new ArrayList<>();
        list.add(row);
        return list;
    }
}
