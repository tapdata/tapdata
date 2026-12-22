# 开源 TM（`manager/tm`）L1 / L2 集成测试速查

## 一次配置（三仓共享）

```bash
mkdir -p ~/.tapdata
# 创建 ~/.tapdata/it.env（不进 Git），按需填入 DBF_IT_ENDPOINT 与 DBF_IT_ADMIN_KEY（或静态 TAPDATA_IT_MONGO_URI）
```

## 三档底座与标杆样板

| 档位 | 适用场景 | 继承 / 底座 | 标杆类 |
|---|---|---|---|
| **L1-lite** | 内存多 Service 协作与规范守卫（无外部库，毫秒级） | `@Tag("tm-l1-lite")` | `com.tapdata.tm.it.guard.ItHygieneGuardIT` |
| **TM-L1 Storage** | 单组件真实 MongoDB 契约（不起完整 `TMApplication`） | `@RequiresMongo` + `MongoTestGate` | `com.tapdata.tm.init.PatchesRunnerIT` |
| **TM-L1 Full / L2** | 完整 `TMApplication` + 真 MongoDB + 真 HTTP `AuthFilter` + 真 WS `/ws/agent` + 进程内 SMTP/Webhook/LDAP/SAML/License | 继承 `AbstractTmIntegrationTest` + `TmTestData` + `MinimalEngineClient` + `MinimalClusterClient` + `SamlIdpTestFixture` + `TestLicenseHarness` | `TmHarnessCapabilitiesIT` / `TmExternalProtocolHarnessIT` / `TaskDefinitionValidationIT` / `EngineOnlineRescheduleIT` |
| **企业整机 L2** | `-Penterprise` 装配 `tm-enterprise` 的完整 `TMApplication` 跨仓 L2 | 继承 `AbstractTmIntegrationTest` + 类级 `@EnabledIf("...#isEnterpriseRuntime")` | `EnterpriseTmAssemblyCapabilitiesIT` |

> **关键细节**：`AbstractTmIntegrationTest` 真实 HTTP 通道默认发送非 Agent 浏览器 UA（`TapData-IT-Browser/1.0`），避免 JDK `HttpClient` 默认 `Java-http-client` 误触 `isAgentReq()` 免鉴权；需测 Agent 明文接口时请显式使用 `agentBearerHeaders(token)`。

## 本地运行

- **IDEA 直接运行**：配置好 `~/.tapdata/it.env` 后，直接点测试类/方法左侧绿色小三角运行或 Debug（无需手动配环境变量）。
- **终端标准命令**（`-Pit` 自动跳过重复单测、只跑 Failsafe IT）：

```bash
# 开源默认 (-Poss) 跑单个 IT
cd tapdata
mvn -o -Pit -pl manager/tm verify -Dit.test=TmHarnessCapabilitiesIT

# 跑规范与分类防漏登守卫（无需 DBForge）
mvn -o -Pit -pl manager/tm verify -Dit.test=ItHygieneGuardIT

# 跑企业版整机 L2（需先在 tapdata-enterprise 安装最新 tm-enterprise）
cd tapdata/manager
mvn -o -Penterprise,it -pl tm verify -Dit.test=EnterpriseTmAssemblyCapabilitiesIT
```

## 提 PR 前必查

1. 每个 `@Test` 必须带中文 `@DisplayName` 与对应 `@Tag`；禁止裸写 `Thread.sleep`（用 `ItAwait.awaitUntil`）；
2. 新增 `*IT.java` 必须登记进 `tapdata/.github/it-classification.json`；
3. 运行 `mvn -o -Pit -pl manager/tm verify -Dit.test=ItHygieneGuardIT` 确保 3/3 全绿。
