package io.tapdata.engine.it;

import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.dbforge.sdk.model.DbType;
import io.tapdata.engine.it.mock.MockTM;
import io.tapdata.testsupport.DbForgeLeasePool;
import io.tapdata.testsupport.DbForgeTestGate;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.RealConnectorGate;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Stage A2 引擎增强底座实测（验证 C-02 / C-09 / C-11 / C-12 全链路）：
 * <ol>
 *   <li>DBForge 命名多槽位：独立 {@code pg_src} + {@code pg_tgt} + 真副本集 {@code ext_mongo} 外存；</li>
 *   <li>{@link TaskFixture#prepareCustom} 自定义 3 列物理列序模型；</li>
 *   <li>{@link DirectDbVerifiers.DirectJdbcVerifier} 独立生命周期物理列序、索引、含单引号值查询；</li>
 *   <li>{@link TaskNodeInspector} 运行中引擎节点真实类名内省；</li>
 *   <li>{@link LogCapture} 自动探测 Log4j2 捕获引擎真实日志；</li>
 *   <li>{@link EngineRuntime#restartWithSameStorage()} 挂载同一 MongoDB 外存重启续跑（D1.9 雏形）。</li>
 * </ol>
 */
@DisplayName("Engine A2 增强底座能力实测（Mongo 外存 + 同外存重启 + DirectVerifier + 节点内省 + Log4j2 捕获）")
class EngineHarnessCapabilitiesIT {

	private static final String SRC_CONN_ID = "00000000000000000000001a";
	private static final String TGT_CONN_ID = "00000000000000000000001b";

	@Test
	@DisplayName("DBForge MongoDB 外存 + 自定义列序 + 节点内省 + Log4j2 捕获 + 引擎同外存可控重启续跑")
	void shouldRunWithMongoExternalStorageInspectNodesAndRecoverAcrossEngineRestart() throws Exception {
		DbForgeTestGate.requireOrSkip(
				DbForgeTestGate.isDbForgeConfigured(),
				"DBForge",
				"EngineHarnessCapabilitiesIT 需要供应双 PostgreSQL + 副本集 MongoDB 外存");
		RealConnectorGate.require("postgresql", "mongodb");

		DbForgeLeasePool.LeaseEndpoint srcEp = DbForgeProvisioner.acquireSlot("a2_pg_src", DbType.POSTGRESQL);
		DbForgeLeasePool.LeaseEndpoint tgtEp = DbForgeProvisioner.acquireSlot("a2_pg_tgt", DbType.POSTGRESQL);
		DbForgeLeasePool.LeaseEndpoint extMongo = DbForgeProvisioner.acquireSlot("a2_ext_mongo", DbType.MONGODB);

		DirectDbVerifiers.DirectJdbcVerifier srcDb = DirectDbVerifiers.jdbc(srcEp.jdbcUrl(), srcEp.username(), srcEp.password());
		DirectDbVerifiers.DirectJdbcVerifier tgtDb = DirectDbVerifiers.jdbc(tgtEp.jdbcUrl(), tgtEp.username(), tgtEp.password());

		String table = "it_a2_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
		srcDb.execute("CREATE TABLE \"" + table + "\" ("
				+ "id INT PRIMARY KEY, "
				+ "code VARCHAR(64) NOT NULL, "
				+ "label VARCHAR(128))");
		srcDb.executeUpdate("INSERT INTO \"" + table + "\" (id, code, label) VALUES (?, ?, ?)", 1, "C-01", "O'Brien's initial");
		srcDb.executeUpdate("INSERT INTO \"" + table + "\" (id, code, label) VALUES (?, ?, ?)", 2, "C-02", "alpha");

		String srcSchema = (srcEp.schema() != null && !srcEp.schema().isBlank()) ? srcEp.schema() : "public";
		String tgtSchema = (tgtEp.schema() != null && !tgtEp.schema().isBlank()) ? tgtEp.schema() : "public";
		TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.postgresql(
				SRC_CONN_ID, srcEp.host(), srcEp.port(), srcEp.username(), srcEp.password(), srcEp.database(), srcSchema);
		TaskFixture.ConnSpec tgtSpec = TaskFixture.ConnSpec.postgresql(
				TGT_CONN_ID, tgtEp.host(), tgtEp.port(), tgtEp.username(), tgtEp.password(), tgtEp.database(), tgtSchema);

		Field idField = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
		idField.setPrimaryKeyPosition(1);
		Field codeField = TaskFixture.field("code", "character varying(64)", "{\"type\":10,\"bytes\":64}", false, 2);
		Field labelField = TaskFixture.field("label", "character varying(128)", "{\"type\":10,\"bytes\":128}", false, 3);
		TaskFixture.TableModelSpec model = TaskFixture.TableModelSpec.table(table, Arrays.asList(idField, codeField, labelField));

		EngineRuntime.EngineRuntimeConfig cfg = new EngineRuntime.EngineRuntimeConfig();
		cfg.connectorJarDir = resolveConnectorJarDir();
		cfg.externalStorageType = "mongodb";
		cfg.externalStorageUri = extMongo.mongoUri();

		EngineRuntime runtime = EngineRuntime.start(cfg);
		try (LogCapture logs = LogCapture.startByNames("io.tapdata.engine.it", "io.tapdata.flow.engine")) {
			assertEquals("log4j2", logs.backendName(), "引擎运行时应自动探测 Log4j2 后端");

			TaskDto task = TaskDtoBuilder.buildMigrateTask(
					null, "it-a2-harness-" + table, SRC_CONN_ID, TGT_CONN_ID, Collections.singletonList(table));
			TaskFixture.prepareCustom(
					runtime,
					task,
					Arrays.asList(srcSpec, tgtSpec),
					Map.of(TaskDtoBuilder.SOURCE_NODE_ID, Collections.singletonList(model))
			);

			String taskId = runtime.submitTask(task);
			runtime.awaitTaskStatus(taskId, 120, TaskDto.STATUS_RUNNING);
			runtime.awaitSyncStage(taskId, "CDC", 120);

			// 1. 节点内省断言真实运行类名
			String srcNodeClass = TaskNodeInspector.awaitNodeClassSimpleName(taskId, TaskDtoBuilder.SOURCE_NODE_ID, 30);
			String tgtNodeClass = TaskNodeInspector.awaitNodeClassSimpleName(taskId, TaskDtoBuilder.TARGET_NODE_ID, 30);
			assertTrue(srcNodeClass.contains("SourcePdk"), "源节点应为 SourcePdk 类型: " + srcNodeClass);
			assertTrue(tgtNodeClass.contains("TargetPdk"), "目标节点应为 TargetPdk 类型: " + tgtNodeClass);

			// 2. 独立 DirectJdbcVerifier 断言物理列序、索引、含单引号数据与实时增量
			awaitCondition(() -> {
				try {
					return tgtDb.tableExists(table) && tgtDb.count(table) == 2;
				} catch (Exception e) {
					return false;
				}
			}, 60, "目标表应同步完成 2 条全量数据");
			assertEquals(List.of("id", "code", "label"), tgtDb.columnOrder(table), "目标表物理列序应严格遵循自定义列序");
			assertFalse(tgtDb.indexNames(table).isEmpty(), "目标表应建有主键索引");
			Map<String, Object> row1 = tgtDb.queryRowByPk(table, "id", 1);
			assertNotNull(row1);
			assertEquals("O'Brien's initial", row1.get("label"));

			// 实时增量写 1 条，确认 syncProgressHistory 已捕获上报
			srcDb.executeUpdate("INSERT INTO \"" + table + "\" (id, code, label) VALUES (?, ?, ?)", 3, "C-03", "live-cdc");
			awaitCondition(() -> {
				try {
					return tgtDb.count(table) == 3;
				} catch (Exception e) {
					return false;
				}
			}, 60, "实时 CDC 第 3 行应送达目标");
			assertFalse(runtime.tm().getSyncProgressHistory(taskId).isEmpty(), "MockTM 应记录 syncProgress 上报历史");
			org.apache.logging.log4j.LogManager.getLogger(EngineHarnessCapabilitiesIT.class)
					.info("a2-log4j2-harness-probe-ok");
			assertTrue(logs.contains("INFO", "a2-log4j2-harness-probe-ok"),
					"LogCapture(log4j2) 应捕获原生 Log4j2 日志，实际捕获条数=" + logs.events().size());
			assertTrue(logs.events().stream().anyMatch(e -> e.loggerName().startsWith("io.tapdata.flow.engine")),
					"LogCapture(log4j2) 应捕获生产引擎 io.tapdata.flow.engine 真实日志");

			// 3. 停止任务并重启引擎（保留同一 MockTM + 同一 DBForge MongoDB 外存）
			runtime.requestStopTask(taskId);
			runtime.awaitTaskStatus(taskId, 60, TaskDto.STATUS_STOP, "stopped");

			// 停机窗口期间向源库写入新行，随后重建 EngineRuntime 挂载同一 MongoDB 外存
			srcDb.executeUpdate("INSERT INTO \"" + table + "\" (id, code, label) VALUES (?, ?, ?)", 4, "C-04", "downtime-after-restart");

			runtime = runtime.restartWithSameStorage();
			// 原地置回 wait_run 续跑（保留 MockTM 中已持久的 syncProgress + 同一 MongoDB 外存）
			runtime.resubmitExistingTask(taskId);
			runtime.awaitTaskStatus(taskId, 120, TaskDto.STATUS_RUNNING);

			awaitCondition(() -> {
				try {
					return tgtDb.count(table) == 4 && tgtDb.queryRowByPk(table, "id", 4) != null;
				} catch (Exception e) {
					return false;
				}
			}, 90, "引擎同外存重启后停机窗口第 4 行应补齐至目标");

			Map<String, Object> row4 = tgtDb.queryRowByPk(table, "id", 4);
			assertEquals("downtime-after-restart", row4.get("label"));

			runtime.requestStopTask(taskId);
			runtime.awaitTaskStatus(taskId, 60, TaskDto.STATUS_STOP, "stopped");
		} finally {
			runtime.close();
		}
	}

	@Test
	@DisplayName("包 3 组合积木：EngineFeatureHarness + CuttableLink + StandardJs 加工链 + HeldJdbcTransaction SAVEPOINT 回滚 + 红线断言库")
	void shouldRunComposedHarnessWithJsPipelineCuttableLinkSavepointRollbackAndRedLines() throws Exception {
		try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
			MockTM.ThrottleMock throttleMock = h.tm().enableThrottleMock();
			assertNotNull(throttleMock);

			EngineFeatureHarness.DbPair pair = h.postgresToPostgres("pack3_js");
			String table = pair.table();
			pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
			pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" (id, name) VALUES (1, 'alpha'), (2, 'beta')");

			Field pkId = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
			pkId.setPrimaryKeyPosition(1);
			List<Field> fields = Arrays.asList(
					pkId,
					TaskFixture.field("name", "character varying(64)", "{\"type\":10,\"bytes\":64}", false, 2)
			);

			// 挂载 CuttableLink 代理到源连接，并用强类型流式管线插入 StandardJsProcessorNode
			try (CuttableLink sourceLink = CuttableLink.wrap(pair.sourceSpec())) {
				String taskIdHex = h.newObjectIdHex();
				TaskDto task = TaskDtoBuilder.syncPipeline(
								taskIdHex, "pack3-js-pipeline",
								sourceLink.proxiedSpec().id, table,
								pair.targetSpec().id, table)
						.addStandardJs("js-upper", "record.name = String(record.name).toUpperCase(); return record;")
						.build();
				TaskDtoBuilder.configureBatchAndConcurrency(task, 200, 200, 500L, null, null);

				// 验证包 3 其余强类型拓扑工厂构造出的 DAG 结构合法完整
				TaskDto mergeSample = TaskDtoBuilder.buildMergeTask(
						h.newObjectIdHex(), "merge-sample",
						pair.sourceSpec().id, "orders", pair.sourceSpec().id, "order_items",
						pair.targetSpec().id, "orders_merged", "id", "order_id", "items", true);
				assertEquals(4, mergeSample.getDag().getNodes().size());
				assertEquals(3, mergeSample.getDag().getEdges().size());
				TaskDto shareCdcSample = TaskDtoBuilder.buildLogCollectorTask(
						h.newObjectIdHex(), "share-cdc-sample", pair.sourceSpec().id, "Postgres", List.of(table));
				assertEquals(TaskDto.SYNC_TYPE_LOG_COLLECTOR, shareCdcSample.getSyncType());
				TaskDto memCacheSample = TaskDtoBuilder.buildMemCacheTask(
						h.newObjectIdHex(), "mem-cache-sample", pair.sourceSpec().id, table, "it_cache", "id", List.of("id", "name"));
				assertEquals(TaskDto.SYNC_TYPE_MEM_CACHE, memCacheSample.getSyncType());

				String taskId = h.prepareAndStartCdc(
						sourceLink.proxiedSpec(),
						pair.targetSpec(),
						task,
						List.of(TaskFixture.TableModelSpec.table(table, fields)));

				// 1. 全量 + JS 加工结果断言（红线：物理列序 + 哨兵行）
				EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "ALPHA"), Duration.ofSeconds(60));
				EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2, Map.of("name", "BETA"), Duration.ofSeconds(60));
				EngineRedLineAssertions.assertPhysicalColumnOrder(pair.targetJdbc(), table, List.of("id", "name"));
				EngineRedLineAssertions.assertSentinelRowIntact(pair.targetJdbc(), table, "id", 1);

				// 2. C-14 HeldJdbcTransaction SAVEPOINT 部分回滚隔离：id=10 提交，id=11 回滚绝不泄漏
				try (HeldJdbcTransaction tx = pair.sourceJdbc().beginTransaction()) {
					tx.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 10, "committed_row");
					tx.savepoint("sp_rollback");
					tx.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 11, "rolled_back_row");
					tx.rollbackTo("sp_rollback");
					tx.commit();
				}

				// 3. 插入后续存活哨兵行 id=12，待 id=10 与 id=12 均落目标后断言被回滚的 id=11 绝未泄漏
				pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" (id, name) VALUES (12, 'liveness')");
				EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 10, Map.of("name", "COMMITTED_ROW"), Duration.ofSeconds(60));
				EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 12, Map.of("name", "LIVENESS"), Duration.ofSeconds(60));
				assertNull(pair.targetJdbc().queryRowByPk(table, "id", 11),
						"SAVEPOINT 回滚的行 id=11 绝不能泄漏到目标库");
				assertEquals(4L, pair.targetJdbc().count(table), "目标库应精确为 4 行（1,2,10,12）");

				h.stopCleanly(taskId);
			}
		}
	}

	private static File resolveConnectorJarDir() {
		Path preferred = RealConnectorGate.resolvePreferredJarDir();
		return preferred != null ? preferred.toFile() : new File(System.getProperty("user.home"), ".m2/repository/io/tapdata");
	}

	private static void awaitCondition(java.util.function.BooleanSupplier cond, long timeoutSeconds, String msg) {
		ItAwait.awaitUntil(Duration.ofSeconds(timeoutSeconds), Duration.ofMillis(500), cond, msg);
	}
}
