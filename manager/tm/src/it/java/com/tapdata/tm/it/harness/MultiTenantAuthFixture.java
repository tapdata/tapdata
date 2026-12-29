package com.tapdata.tm.it.harness;

import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.utils.RC4Util;
import org.bson.types.ObjectId;

import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 多租户 / RBAC / 4 态用户快捷身份夹具（服务 {@code TM-11} 权限认证与 {@code TM-20.4} 遗留端点 401/403 防线）。
 *
 * <p>基于 {@link TmTestData} 自动跟踪与清理，一行构建可直接发起真实 HTTP / MockMvc 调用的身份句柄。
 */
public final class MultiTenantAuthFixture {

    public static final int ACCOUNT_STATUS_FROZEN = 0;
    public static final int ACCOUNT_STATUS_ACTIVE = 1;
    public static final int ACCOUNT_STATUS_PENDING = 2;

    private final TmTestData seed;

    public MultiTenantAuthFixture(TmTestData seed) {
        this.seed = seed;
    }

    /** 单个已落库测试身份句柄（含 UserDetail、明文登录密码、真实 AccessToken 与标准 HTTP 鉴权头）。 */
    public record Identity(
            UserDetail user,
            String tenantId,
            String plainPassword,
            String accessToken,
            ObjectId roleId) {

        public Map<String, String> bearerHeaders() {
            Map<String, String> headers = new LinkedHashMap<>();
            headers.put("Authorization", "Bearer " + accessToken);
            return headers;
        }

        public Map<String, String> accessTokenHeader() {
            Map<String, String> headers = new LinkedHashMap<>();
            headers.put("access_token", accessToken);
            return headers;
        }

        public String loginPayloadJson() {
            try {
                String encrypted = RC4Util.encrypt("Gotapd8", plainPassword);
                return "{\"email\":\"" + user.getEmail() + "\",\"password\":\"" + encrypted + "\"}";
            } catch (Exception e) {
                throw new IllegalStateException("RC4 加密登录密码失败", e);
            }
        }
    }

    /** 双租户隔离句柄对（用于跨租户越权访问 403/404 边界测试）。 */
    public record TwoTenants(Identity tenantA, Identity tenantB) {
    }

    /** 创建指定租户下的正常激活管理员身份。 */
    public Identity admin(String tenantId) {
        String pwd = "ItAdmin#2026!";
        UserDetail user = seed.seedUserWithState(tenantId, pwd, 1, ACCOUNT_STATUS_ACTIVE, true);
        String token = seed.seedAccessToken(user);
        return new Identity(user, tenantId, pwd, token, null);
    }

    /** 创建指定租户下的正常激活普通用户（无额外权限点）。 */
    public Identity regularUser(String tenantId) {
        String pwd = "ItUser#2026!";
        UserDetail user = seed.seedUserWithState(tenantId, pwd, 0, ACCOUNT_STATUS_ACTIVE, true);
        String token = seed.seedAccessToken(user);
        return new Identity(user, tenantId, pwd, token, null);
    }

    /** 创建指定租户下绑定 RBAC 权限点的普通用户。 */
    public Identity userWithPermissions(String tenantId, String... permissionNames) {
        String pwd = "ItPerm#2026!";
        UserDetail user = seed.seedUserWithState(tenantId, pwd, 0, ACCOUNT_STATUS_ACTIVE, true);
        ObjectId roleId = seed.seedUserPermissions(user, permissionNames);
        String token = seed.seedAccessToken(user);
        return new Identity(user, tenantId, pwd, token, roleId);
    }

    /** 创建待审批（未激活）用户：{@code account_status=2, emailVerified=true} → 登录应被拒返回 {@code WAITING_APPROVE}。 */
    public Identity unapprovedUser(String tenantId) {
        String pwd = "ItWait#2026!";
        UserDetail user = seed.seedUserWithState(tenantId, pwd, 0, ACCOUNT_STATUS_PENDING, true);
        return new Identity(user, tenantId, pwd, "", null);
    }

    /** 创建未验证邮箱用户：{@code account_status=2, emailVerified=false} → 登录应被拒返回 {@code EMAIL_NON_VERIFLED}。 */
    public Identity unverifiedEmailUser(String tenantId) {
        String pwd = "ItMail#2026!";
        UserDetail user = seed.seedUserWithState(tenantId, pwd, 0, ACCOUNT_STATUS_PENDING, false);
        return new Identity(user, tenantId, pwd, "", null);
    }

    /** 创建已冻结用户：{@code account_status=0} → 登录应被拒返回 {@code Account.disabled}。 */
    public Identity frozenUser(String tenantId) {
        String pwd = "ItFreeze#2026!";
        UserDetail user = seed.seedUserWithState(tenantId, pwd, 0, ACCOUNT_STATUS_FROZEN, true);
        return new Identity(user, tenantId, pwd, "", null);
    }

    /** 为指定用户签发一个已过期的 AccessToken（created/last_updated 置 30 天前，稳定超出默认 14 天 TTL，验证 401 拒收）。 */
    public Map<String, String> expiredBearerHeaders(UserDetail user) {
        String token = "it-expired-" + new ObjectId().toHexString();
        Date past = new Date(System.currentTimeMillis() - 30L * 24 * 3600 * 1000L);
        org.bson.Document doc = new org.bson.Document("_id", token)
                .append("ttl", 60L)
                .append("created", past)
                .append("userId", new ObjectId(user.getUserId()))
                .append("last_updated", past)
                .append("authType", "access_code");
        seed.seedRawBson(TmTestData.COLL_ACCESS_TOKEN, doc);
        return Collections.singletonMap("Authorization", "Bearer " + token);
    }

    /** 一键构造两个完全隔离的租户普通用户（自动生成唯一 tenantId）。 */
    public TwoTenants twoIsolatedTenants() {
        String prefix = new ObjectId().toHexString().substring(16);
        return new TwoTenants(regularUser("tenant-a-" + prefix), regularUser("tenant-b-" + prefix));
    }
}
