# 开源引擎（`iengine/iengine-app`）L1 / L2 集成测试速查

> 引擎集成测试在真实 `EngineRuntime`（DAAS 形态 + Hazelcast + RocksDB 或 DBForge 副本集 MongoDB 外存）中运行真实 PDK 连接器与 DBForge 源/目标数据库，控制面交互由进程内 Undertow `MockTM`（HTTP + `/ws/agent`）提供。

## 一次准备（JDK 17 + DBForge + 连接器 Shaded Jar）

1. **必须使用 JDK 17（严禁 JDK 18+，且禁止 `-ea`）**：`chronicle-core` 在 JDK 18+ 无法初始化；`-ea` 会触发 MySQL Debezium 连接器 `ChangeEventQueue.disableBuffering` 断言假失败。
2. **DBForge 凭证**：在 `~/.tapdata/it.env`（或 `.env.it.local`）填入 `DBF_IT_ENDPOINT` 与 `DBF_IT_ADMIN_KEY`。
3. **准备连接器 Shaded Jar**（默认落到 `~/.tapdata/it-connector-jars`，`RealConnectorGate` 自动按 `ENGINE_IT_CONNECTOR_JAR_DIR → ~/.tapdata/it-connector-jars → ~/.m2` 三级发现并验 `*spec*.json`）：
   ```bash
   cd tapdata
   ./scripts/prepare-connectors.sh --from-nexus <bomVersion>
   # 或复用本地 tapdata-connectors 局部编译：
   ./scripts/prepare-connectors.sh --checkout ../tapdata-connectors
   ```

## 核心底座速查

| 类 | 作用 |
|---|---|
| `EngineRuntime` | 启停引擎 + `MockTM`；支持 RocksDB / DBForge MongoDB 外存双模式、`closeEngineOnly()` + `restartWithSameStorage()` 同外存可控重启、`resubmitExistingTask()`、`awaitSyncStage()` 遇 `error` 秒级快败；IDE 直接运行时自动隔离到 `target/engine-it-work/ide-<pid>` |
| `EngineFeatureHarness` | 组合式特性 IT 入口（不强绑 `EngineIT` 16 条模板）：支持 `mysqlToMysql` / `mysqlToPostgres` / `mysqlToMongo` / `postgresToMysql` / `openWithMongoExternalStorage()`、一键 `prepareAndStartCdc` / `stopCleanly` / `awaitRowCount` / `awaitRowEquals` 与退出自动清表停任务 |
| `MockTM` & `ThrottleMock` | 进程内 HTTP + WS 桩；支持 `getMilestoneSnapshots`、`getSyncProgressHistory`、`getMonitoringLogs`、`getMeasurements`、`getErrorEvents`、`getAlarms`、`getTaskInspectResults`、`registerExternalStorage`、`injectHttpFault`、`disconnectAllAgents` 以及 `enableThrottleMock()`（覆盖 6 个真实节流接口） |
| `CuttableLink` / `TcpResetProxy` | 进程内可一键 `cut()` / `restore()` 的源/目标数据库 TCP 代理，用于断网、重连、半开连接与流控恢复用例 |
| `HeldJdbcTransaction` | 独立 `autoCommit=false` JDBC 会话，支持 `savepoint` / `rollbackTo` / `commit` / `rollback` 与退出自动回滚，用于长事务与部分回滚隔离验证 |
| `DbForgeProvisioner` / `DbForgeLeasePool` | DBForge 命名多槽位动态库申请（`mysql_src`/`mysql_tgt`/`ext_mongo`），带开发者归属 `owner` 与自动释放 |
| `TaskDtoBuilder` / `TaskFixture` | 单表 sync/migrate、强类型流式管线 `migratePipeline`/`syncPipeline`（`addNode`、`addStandardJs`）、`buildMergeTask`（主从合并）、`buildLogCollectorTask`（共享挖掘）、`buildMemCacheTask`（共享缓存）、批量/并发/无主键/共享挖掘配置，以及 DDL（`null` vs `[]`）、写策略、`exactly-once` |
| `DirectDbVerifiers` / `TaskNodeInspector` | 独立生命周期 JDBC/Mongo 旁路校验（`INFORMATION_SCHEMA` 物理列序/列类型/索引、分区表与视图、只读账号/权限切换、参数化单引号查询、Mongo `$unset`）+ 运行中节点类名内省 |
| `EngineRedLineAssertions` | 固化 12 条防假绿红线断言（DDL `INFORMATION_SCHEMA` 落库与物理列序、`exactly-once` 真实启用、节点运行时类检查、纯增量零快照幽灵、哨兵行防全删、零异常报错等） |
| `EngineIT` | 16 条通用用例抽象基类；新增源→目标组合只需继承并声明配置（参考 `MySql2MySqlIT`、`MySqlMongoIT`、`MySql2PostgresIT`） |
| `EngineItHygieneGuardIT` | 规范与 `.github/it-classification.json` 防漏登守卫（无需 DBForge，毫秒级） |

## 本地运行

- **终端标准命令**（`-Pit` 自动跳过 Surefire 单测、启用 Failsafe 与多进程 Fork 隔离）：
  ```bash
  export JAVA_HOME=/Library/Java/JavaVirtualMachines/zulu-17.jdk/Contents/Home
  cd tapdata

  # 跑单个引擎 IT
  mvn -o -Pit -pl iengine/iengine-app verify -Dit.test=MySql2MySqlIT
  mvn -o -Pit -pl iengine/iengine-app verify -Dit.test=EngineHarnessCapabilitiesIT

  # 跑规范与分类防漏登守卫（无需 DBForge）
  mvn -o -Pit -pl iengine/iengine-app verify -Dit.test=EngineItHygieneGuardIT
  ```
- **IDEA 绿三角直接运行**：在 `Run/Debug Configurations → Edit Configuration Templates → JUnit` 设一次 JDK 17，取消勾选 `Enable assertions`（移除 `-ea`），并粘贴以下 VM Options：
  ```text
  --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.security=ALL-UNNAMED --add-opens=java.base/sun.security.rsa=ALL-UNNAMED --add-opens=java.base/sun.security.x509=ALL-UNNAMED --add-opens=java.base/sun.security.util=ALL-UNNAMED --add-opens=java.xml/com.sun.org.apache.xerces.internal.jaxp.datatype=ALL-UNNAMED --add-exports=java.base/jdk.internal.ref=ALL-UNNAMED --add-exports=java.base/sun.nio.ch=ALL-UNNAMED --add-exports=jdk.unsupported/sun.misc=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.time=ALL-UNNAMED --add-opens=java.management/sun.management=ALL-UNNAMED --add-opens=jdk.management/com.sun.management.internal=ALL-UNNAMED --add-opens=java.base/jdk.internal.loader=ALL-UNNAMED
  ```

## 提 PR 前必查

1. 核对总蓝图 12 条防假绿红线（如 DDL `disabledEvents=[]`、旁路查 `INFORMATION_SCHEMA`、优雅停断言 `LogCapture.assertNoErrors()`）；
2. 新增 `*IT.java` 必须登记进 `tapdata/.github/it-classification.json`，并跑通 `EngineItHygieneGuardIT`；
3. 若改动了引擎底座供企业仓 `iengine-enterprise` 复用，执行 `./scripts/sync-oss-it.sh` 安装新版 `iengine-app:lib` 与 `iengine-app:tests`。
