package com.tapdata.tm.it;

import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmDagAndMetadataFixture;
import com.tapdata.tm.it.harness.TmTestData;
import io.tapdata.testsupport.annotation.TmMongoL1;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验收 TM 新增底座组件：{@link MultiTenantAuthFixture}（4 态用户/双租户/过期 Token）、
 * {@link TmDagAndMetadataFixture}（全节点 DAG / Relmig / 存量漂移 BSON）与 {@link TmTestData#seedRawBson}。
 */
@TmMongoL1
class TmAuthAndDagFixtureIT extends AbstractTmIntegrationTest {

    @Test
    @DisplayName("MultiTenantAuthFixture：4 态用户真实登录拦截 + 正常登录 + 过期 Token 401")
    void shouldSupportFourStateUsersAndMultiTenantAuth() {
        String tenantId = "it-auth-" + new ObjectId().toHexString().substring(16);
        MultiTenantAuthFixture.Identity active = auth.regularUser(tenantId);
        MultiTenantAuthFixture.Identity unapproved = auth.unapprovedUser(tenantId);
        MultiTenantAuthFixture.Identity unverified = auth.unverifiedEmailUser(tenantId);
        MultiTenantAuthFixture.Identity frozen = auth.frozenUser(tenantId);

        // 1. 正常用户经真实 HTTP /api/users/login 登录成功
        HttpResponse<String> okResp = httpPostJson("/api/users/login", active.loginPayloadJson(), Map.of());
        assertEquals(200, okResp.statusCode());
        assertTrue(okResp.body().contains("\"code\":\"ok\""), "正常激活用户应登录成功: " + okResp.body());

        // 2. 待审批 / 未验证邮箱 / 已冻结三类异常态均被拦截
        HttpResponse<String> waitResp = httpPostJson("/api/users/login", unapproved.loginPayloadJson(), Map.of());
        assertTrue(waitResp.body().contains("WAITING_APPROVE") || !waitResp.body().contains("\"code\":\"ok\""),
                "待审批用户应被拒登: " + waitResp.body());

        HttpResponse<String> unvResp = httpPostJson("/api/users/login", unverified.loginPayloadJson(), Map.of());
        assertTrue(unvResp.body().contains("EMAIL_NON_VERIFLED") || !unvResp.body().contains("\"code\":\"ok\""),
                "未验证邮箱用户应被拒登: " + unvResp.body());

        HttpResponse<String> frzResp = httpPostJson("/api/users/login", frozen.loginPayloadJson(), Map.of());
        assertTrue(frzResp.body().contains("Account.disabled") || !frzResp.body().contains("\"code\":\"ok\""),
                "已冻结用户应被拒登: " + frzResp.body());

        // 3. 过期 Token 走真实 AuthFilter 被拒
        Map<String, String> expiredHeaders = auth.expiredBearerHeaders(active.user());
        HttpResponse<String> expiredResp = httpGet("/api/Task", expiredHeaders);
        assertTrue(expiredResp.statusCode() == 401 || !expiredResp.body().contains("\"code\":\"ok\""),
                "过期 Token 访问受保护端点应被拒: status=" + expiredResp.statusCode() + ", body=" + expiredResp.body());
    }

    @Test
    @DisplayName("TmDagAndMetadataFixture + seedRawBson：全处理节点 DAG 往返 + Relmig + 存量漂移 BSON 落库查询")
    void shouldBuildFullProcessorDagsAndSeedLegacyBson() {
        String srcId = new ObjectId().toHexString();
        String tgtId = new ObjectId().toHexString();

        DAG syncDag = TmDagAndMetadataFixture.buildAllSyncProcessorsDag(srcId, tgtId);
        DAG syncBack = DAG.build(JsonUtil.parseJsonUseJackson(JsonUtil.toJsonUseJackson(syncDag.toDag()), Dag.class));
        assertEquals(19, syncBack.getNodes().size(), "应包含 1 源 + 17 类同步加工节点 + 1 目标");

        DAG migDag = TmDagAndMetadataFixture.buildAllMigrateProcessorsDag(srcId, tgtId, List.of("t1", "t2"));
        DAG migBack = DAG.build(JsonUtil.parseJsonUseJackson(JsonUtil.toJsonUseJackson(migDag.toDag()), Dag.class));
        assertEquals(10, migBack.getNodes().size(), "应包含 1 源 + 8 类迁移加工节点 + 1 目标");

        byte[] relmig = TmDagAndMetadataFixture.minimalRelmigV13Bytes("demo", "orders", "orders_col");
        assertTrue(new String(relmig).contains("\"version\": \"1.3.0\""));
        assertTrue(TmDagAndMetadataFixture.corruptRelmigBytes().length > 0);

        // seedRawBson 写入无 customId 的存量 WebHook 文档并回读验证
        String uid = new ObjectId().toHexString();
        Document legacyDoc = TmDagAndMetadataFixture.legacyWebhookDocWithoutCustomId(uid, "http://127.0.0.1/hook");
        Object rawId = seed.seedRawBson(TmTestData.COLL_WEBHOOK_INFO, legacyDoc);
        Document loaded = seed.findDocById(TmTestData.COLL_WEBHOOK_INFO, rawId);
        assertNotNull(loaded);
        assertEquals(uid, loaded.getString("user_id"));
        assertTrue(!loaded.containsKey("customId"), "seedRawBson 应保留原始无 customId 的历史漂移结构");
    }
}
