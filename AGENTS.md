# AGENTS.md — TapData L1/L2 集成测试路由指引

> **作用域声明**：本文件规则**仅在处理 L1/L2 集成测试（`src/it/`、`tapdata/tapdata-baseit` Issue、IT 门禁）时生效**；日常业务功能开发与缺陷修复请直接忽略本文件，勿受「默认不改 `src/main`」限制。

## 1. 先拉取唯一权威规范（无需 clone `tapdata-baseit`）

动手编写或修改集成测试前，先通过 `gh` 在线读取最新权威规范与目标子模块 Issue（公共底座 `io.tapdata:tapdata-test-support` 已发布至 Nexus，由 Maven 自动拉取）：

```bash
# 1) Coding Agent 执行手册（6 态 Issue 流程、回写 4 护栏、Strict XFAIL 闭环）
gh api -H "Accept: application/vnd.github.raw" repos/tapdata/tapdata-baseit/contents/AGENTS.md

# 2) 源码实查 6 条纠偏 + 12 条防假绿红线 + 6 条缺陷判定铁律（提缺陷单前必核）
gh api -H "Accept: application/vnd.github.raw" repos/tapdata/tapdata-baseit/contents/docs/SOURCE_AUDIT_AND_REDLINES.md

# 3) 查看/认领目标测试子模块 Issue 与预置种子用例
gh issue view <ISSUE_NUM> --repo tapdata/tapdata-baseit
```

## 2. 本仓 IT 底座速查与卫生守卫

- **Engine IT 底座与配置**：`iengine/iengine-app/src/it/README.md`
- **TM IT 底座与配置**：`manager/tm/src/it/README.md`
- **IT 分类登记表**：`.github/it-classification.json`（新增任意 `*IT.java` 必须登记）
- **最小卫生守卫命令（零外库，毫秒级）**：
  ```bash
  # 确保使用 JDK 17（macOS: export JAVA_HOME=$(/usr/libexec/java_home -v 17)）
  mvn -o -Pit -pl iengine/iengine-app verify -Dit.test=EngineItHygieneGuardIT
  mvn -o -Pit -pl manager/tm verify -Dit.test=ItHygieneGuardIT
  ```

## 3. IT 任务 5 条硬红线（速记）

1. **默认不改业务源码**：IT 任务严禁擅自修改 `src/main/java`；命中真实生产缺陷前须逐条核对 **6 条缺陷判定铁律**，再以 `ItAssertions.expectKnownDefect("tapdata/tapdata-baseit#<Issue号>/<DEF-ID>", ...)` 锁定并登记至原 Issue `DEFECTS` 块。
2. **JDK 17 且禁 `-ea`**：引擎与连接器 IT 必须运行在 JDK 17，禁用 JDK 18+ 及 `-ea`。
3. **严禁 `-DskipTests` 跑 IT**：`-DskipTests` 会同时静默跳过 Failsafe；请使用 `-Pit`（必要时配 `-Dtest=NONE -Dsurefire.failIfNoSpecifiedTests=false`），交付须实测 `Tests run > 0, Failures: 0, Errors: 0, Skipped: 0`。
4. **环境与门禁变量**：真 MongoDB 识别 `TAPDATA_IT_MONGO_URI`（不是 `-Dit.mongo.uri`）；依赖 DBForge / `EngineFeatureHarness` 运行前先 `set -a && source ~/.tapdata/it.env && set +a`。
5. **守卫与底座反馈**：新增 `*IT.java` 禁裸写 `Thread.sleep`（用 `ItAwait`）、禁直读自定义环境开关、必登 `.github/it-classification.json` 并跑通 `*HygieneGuardIT`；若遇测试底座自身缺陷或能力缺口，请在 `tapdata/tapdata-baseit` 使用 `[Harness-Bug]` / `[Harness-Feat]` 模板反馈。
