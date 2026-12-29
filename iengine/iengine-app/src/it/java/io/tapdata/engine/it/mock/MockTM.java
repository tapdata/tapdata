package io.tapdata.engine.it.mock;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.undertow.Undertow;
import io.undertow.server.HttpHandler;
import io.undertow.server.HttpServerExchange;
import io.undertow.util.Headers;
import io.undertow.websockets.WebSocketProtocolHandshakeHandler;
import io.undertow.websockets.core.AbstractReceiveListener;
import io.undertow.websockets.core.BufferedTextMessage;
import io.undertow.websockets.core.CloseMessage;
import io.undertow.websockets.core.WebSocketChannel;
import io.undertow.websockets.core.WebSockets;
import io.undertow.websockets.spi.WebSocketHttpExchange;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.zip.GZIPInputStream;

/**
 * Mock 管理端（TM）：模拟引擎部署形态中 TM 对外提供的 MongoDB REST 代理。
 * <p>
 * 引擎通过 {@code RestTemplateOperator}/{@code HttpClientMongoOperator} 与 TM 交互：
 * 任意集合的 CRUD 均映射为 {@code /api/{collection}[?filter=&where=]} 的 HTTP 请求，
 * 响应统一包装为 {@code {"code":"ok","data":...}}。本组件用内存 Map 模拟集合存储，
 * 实现引擎启动与任务运行所需的全部端点：
 * <ul>
 *   <li>登录：POST users/generatetoken（返回 LoginResp）、GET user/{id}（返回 User）</li>
 *   <li>通用集合：GET 查询（filter/where）、POST 插入/更新（update/upsertWithWhere/{id}）、DELETE</li>
 *   <li>特殊端点：Workers/singleton-lock、Workers/health、{collection}/count、
 *       {collection}/transformAllParam/{taskId}、DatabaseTypes/pdkHash/{pdkHash}、pdk/jar/v2</li>
 * </ul>
 * 测试可通过 {@link #put(String, Map)} 预置数据（Settings/User/Workers/Connections/Task 等），
 * 通过 {@link #find(String)} 读取引擎上报的状态（任务状态/心跳/指标），用于断言。
 * <p>
 * 除 REST 代理外，同一端口还提供 WebSocket 端点 {@code /ws/agent}：引擎 ManagementWebsocketHandler
 * 启动后自动连接（懒连接，首个心跳触发），MockTM 对心跳 ping 回 pong，保持连接健康；引擎经 WS
 * 上报的消息全部记录，测试可经 {@link #getWsMessages(int)} 断言，也可用 {@link #sendToAgent(String, String)}
 * 模拟 TM 主动推送（如 dataSync START/STOP 任务下发消息）。
 * <p>
 * 依赖：Undertow（io.undertow:undertow-core，iengine-app test scope）+ Jackson，无其他第三方依赖。
 */
public class MockTM {

	public static final String SUCCESS_CODE = "ok";

	/** 调试开关：打印收到的每个请求与响应摘要（定位引擎与 TM 交互问题） */
	private static final boolean LOG_REQUESTS = true;
	/** 固定 3 位毫秒 UTC 格式（对齐真实 TM，避免 Linux 9 位纳秒导致 DateUtil 无法识别） */
	private static final DateTimeFormatter ISO_MILLIS_UTC =
			DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

	private final ObjectMapper objectMapper = new ObjectMapper();
	private final Undertow server;
	/** 监听端口：构造时传入（0 表示自动分配），bind 后更新为实际端口 */
	private volatile int port;
	/** 共享状态库（双 MockTM 高可用模式共享业务集合与合成 JAR，同时保留各自独立的 WS 与 HTTP 故障状态） */
	private final SharedStore store;
	/** 并发读写锁，消除多线程 HTTP/WS/测试断言同时修改集合导致的竞态与撕裂 */
	private final Object storeLock;
	private final ConcurrentHashMap<String, List<Map<String, Object>>> collections;
	private final ConcurrentHashMap<String, Map<String, Object>> transformAllParams;
	private final java.util.Set<String> failedTransformAllParams;
	private final ConcurrentHashMap<String, List<Map<String, Object>>> milestoneSnapshots;
	private final ConcurrentHashMap<String, List<String>> reportedSchemaTables;
	private final ConcurrentHashMap<String, Integer> partialSchemaUpdateCounts;
	private final ConcurrentHashMap<String, List<Map<String, Object>>> syncProgressHistory;
	private final ConcurrentHashMap<String, byte[]> syntheticJars;
	private final ConcurrentHashMap<String, Map<String, Map<String, Object>>> skipErrorTables;
	private final ConcurrentHashMap<String, List<List<String>>> recoveredTableRequests;
	private final ConcurrentHashMap<String, List<Long>> retryAlarmUpdates;
	/** 严格 SingletonLock 校验开关：>0 时按生产 WorkerController/WorkerServiceImpl 校验同 process_id 防双启与心跳 tag 冲突 */
	private volatile long strictSingletonLockTimeoutMs = 0L;
	/** WebSocket 会话（每个 MockTM 实例独立）：agentId -> 连接 */
	private final ConcurrentHashMap<String, WebSocketChannel> wsChannels = new ConcurrentHashMap<>();
	/** 引擎经 WebSocket 上报的消息原文（每个 MockTM 实例独立） */
	private final ConcurrentLinkedQueue<String> wsReceivedMessages = new ConcurrentLinkedQueue<>();
	/** 按路径前缀注入的一次性 HTTP 故障（每个 MockTM 实例独立） */
	private final ConcurrentHashMap<String, HttpFaultRule> injectedHttpFaults = new ConcurrentHashMap<>();
	/** 自定义端点处理器（同 method+prefix 覆盖替换，杜绝旧路由遮蔽新路由） */
	private final java.util.concurrent.CopyOnWriteArrayList<CustomEndpointRule> customEndpoints = new java.util.concurrent.CopyOnWriteArrayList<>();

	/** 可在多个 MockTM 实例间共享的底层内存数据存储（模拟多 TM 共享同一 MongoDB）。 */
	public static final class SharedStore {
		final Object lock = new Object();
		final ConcurrentHashMap<String, List<Map<String, Object>>> collections = new ConcurrentHashMap<>();
		final ConcurrentHashMap<String, Map<String, Object>> transformAllParams = new ConcurrentHashMap<>();
		final java.util.Set<String> failedTransformAllParams = ConcurrentHashMap.newKeySet();
		final ConcurrentHashMap<String, List<Map<String, Object>>> milestoneSnapshots = new ConcurrentHashMap<>();
		final ConcurrentHashMap<String, List<String>> reportedSchemaTables = new ConcurrentHashMap<>();
		final ConcurrentHashMap<String, Integer> partialSchemaUpdateCounts = new ConcurrentHashMap<>();
		final ConcurrentHashMap<String, List<Map<String, Object>>> syncProgressHistory = new ConcurrentHashMap<>();
		final ConcurrentHashMap<String, byte[]> syntheticJars = new ConcurrentHashMap<>();
		final ConcurrentHashMap<String, Map<String, Map<String, Object>>> skipErrorTables = new ConcurrentHashMap<>();
		final ConcurrentHashMap<String, List<List<String>>> recoveredTableRequests = new ConcurrentHashMap<>();
		final ConcurrentHashMap<String, List<Long>> retryAlarmUpdates = new ConcurrentHashMap<>();
	}

	public record HttpFaultRule(int statusCode, java.util.concurrent.atomic.AtomicInteger remainingHits) {
	}

	@FunctionalInterface
	public interface CustomEndpointHandler {
		byte[] handle(String method, String resource, Map<String, String> query, byte[] body) throws IOException;
	}

	private record CustomEndpointRule(String method, String resourcePrefix, CustomEndpointHandler handler) {
	}

	private static final class BadRequestException extends RuntimeException {
		private BadRequestException(String message) {
			super(message);
		}
	}

	private volatile String accessCode = "it-access-code";
	private volatile File connectorJarDir;

	public MockTM() {
		this(0, new SharedStore());
	}

	public MockTM(int port) {
		this(port, new SharedStore());
	}

	/** 创建共享同一底层存储的 MockTM 实例（用于双 MockTM 高可用切主测试，WS 会话与故障注入各自独立）。 */
	public MockTM(int port, SharedStore sharedStore) {
		this.port = port;
		this.store = sharedStore != null ? sharedStore : new SharedStore();
		this.storeLock = this.store.lock;
		this.collections = this.store.collections;
		this.transformAllParams = this.store.transformAllParams;
		this.failedTransformAllParams = this.store.failedTransformAllParams;
		this.milestoneSnapshots = this.store.milestoneSnapshots;
		this.reportedSchemaTables = this.store.reportedSchemaTables;
		this.partialSchemaUpdateCounts = this.store.partialSchemaUpdateCounts;
		this.syncProgressHistory = this.store.syncProgressHistory;
		this.syntheticJars = this.store.syntheticJars;
		this.skipErrorTables = this.store.skipErrorTables;
		this.recoveredTableRequests = this.store.recoveredTableRequests;
		this.retryAlarmUpdates = this.store.retryAlarmUpdates;
		this.server = Undertow.builder()
				.addHttpListener(port, "127.0.0.1")
				.setHandler(rootHandler())
				.build();
	}

	public SharedStore sharedStore() {
		return store;
	}

	/** 开启严格 {@code SingletonLock} 防双启与心跳 tag 校验（对齐生产 {@code WorkerController} / {@code WorkerServiceImpl}）。 */
	public void enableStrictSingletonLock(long agentTimeoutMs) {
		this.strictSingletonLockTimeoutMs = Math.max(1_000L, agentTimeoutMs);
	}

	public void disableStrictSingletonLock() {
		this.strictSingletonLockTimeoutMs = 0L;
	}

	/** baseURL，形如 http://127.0.0.1:port/api/ */
	public String getBaseUrl() {
		return "http://127.0.0.1:" + port + "/api/";
	}

	public int getPort() {
		return port;
	}

	/**
	 * 绑定并开始服务。Undertow 的 bind 发生在 start()（构造 build 时不监听端口），
	 * 端口 0（自动分配）时实际端口在 bind 后才能确定，故在此回写 {@link #port}。
	 */
	public void start() {
		try {
			server.start();
		} catch (RuntimeException e) {
			// 端口占用在 start() 才暴露（原 JDK HttpServer 在构造时 bind）：包装为与原一致的提示
			if (isBindException(e)) {
				throw new IllegalStateException("MockTM 端口 " + port + " 已被占用（可能有残留的 IT fork JVM，"
						+ "lsof -nP -iTCP:" + port + " 定位后 kill -9，或换 -Dengine.it.tm.port）", e);
			}
			throw e;
		}
		this.port = ((InetSocketAddress) server.getListenerInfo().get(0).getAddress()).getPort();
	}

	/** 沿 cause 链查找 BindException（Undertow 对 bind 失败的包装层级不固定） */
	private static boolean isBindException(Throwable t) {
		for (Throwable cur = t; cur != null; cur = cur.getCause()) {
			if (cur instanceof java.net.BindException) {
				return true;
			}
		}
		return false;
	}

	public void stop() {
		server.stop();
	}

	public void setAccessCode(String accessCode) {
		this.accessCode = accessCode;
	}

	/** 设置 pdk/jar/v2 下载目录（connector jar 所在目录，可为 null 表示不提供下载） */
	public void setConnectorJarDir(File connectorJarDir) {
		this.connectorJarDir = connectorJarDir;
	}

	/** 注册内存合成的 PDK 连接器 JAR（如 {@code fake-pdk-connector-1.0-SNAPSHOT.jar}），供零外库 Engine IT 使用。 */
	public void registerSyntheticJar(String fileName, byte[] jarBytes) {
		if (fileName != null && jarBytes != null) {
			syntheticJars.put(fileName, jarBytes);
		}
	}

	// ==================== 测试辅助 API ====================

	/** 预置/覆盖集合数据（清空该集合后写入） */
	public void put(String collection, List<Map<String, Object>> docs) {
		synchronized (storeLock) {
			List<Map<String, Object>> copy = new ArrayList<>();
			for (Map<String, Object> doc : docs) {
				copy.add(deepCopy(doc));
			}
			collections.put(collection, copy);
		}
	}

	/** 追加一条文档 */
	public void insert(String collection, Map<String, Object> doc) {
		synchronized (storeLock) {
			collections.computeIfAbsent(collection, k -> new ArrayList<>()).add(deepCopy(doc));
		}
	}

	/** 兼容保留的派发标记（Fencing 现已由 agentId/taskRecordId/状态机规则精确判定，不再依赖时间窗口）。 */
	public void markTaskDispatched(String taskId) {
		// no-op: fencing uses explicit agentId/taskRecordId/status validation
	}

	/** 原子改派任务归属（在单把锁内同时更新 agentId、taskRecordId、status=wait_run 与 pingTime，零中间态撕裂）。 */
	public void atomicReassignTask(String taskId, String newAgentId, String newTaskRecordId) {
		synchronized (storeLock) {
			List<Map<String, Object>> list = collections.get("Task");
			if (list == null) {
				return;
			}
			for (Map<String, Object> doc : list) {
				if (taskId.equals(String.valueOf(doc.get("_id")))) {
					doc.put("agentId", newAgentId);
					if (newTaskRecordId != null && !newTaskRecordId.isBlank()) {
						doc.put("taskRecordId", newTaskRecordId);
					}
					doc.put("status", "wait_run");
					doc.put("pingTime", System.currentTimeMillis());
					return;
				}
			}
		}
	}

	/** 按 {@code _id} upsert 单条文档：已存在则整体替换该条，不存在则追加。 */
	public void upsert(String collection, Map<String, Object> doc) {
		synchronized (storeLock) {
			List<Map<String, Object>> list = collections.computeIfAbsent(collection, k -> new ArrayList<>());
			String id = String.valueOf(doc.get("_id"));
			for (int i = 0; i < list.size(); i++) {
				if (id.equals(String.valueOf(list.get(i).get("_id")))) {
					list.set(i, deepCopy(doc));
					return;
				}
			}
			list.add(deepCopy(doc));
		}
	}

	/** 按 {@code _id} 删除集合内单条文档（线程安全）。 */
	public void deleteById(String collection, String id) {
		synchronized (storeLock) {
			List<Map<String, Object>> list = collections.get(collection);
			if (list == null) {
				return;
			}
			list.removeIf(doc -> id.equals(String.valueOf(doc.get("_id"))));
		}
	}

	/** 就地更新集合内指定文档的字段（线程安全）。 */
	public void updateField(String collection, String id, String field, Object value) {
		synchronized (storeLock) {
			List<Map<String, Object>> list = collections.get(collection);
			if (list == null) {
				return;
			}
			for (Map<String, Object> doc : list) {
				if (id.equals(String.valueOf(doc.get("_id")))) {
					doc.put(field, value);
					return;
				}
			}
		}
	}

	/** 预置 Task/transformAllParam/{taskId} 文档（任务模型推演所需全部参数） */
	public void putTransformAllParam(String taskId, Map<String, Object> doc) {
		transformAllParams.put(taskId, deepCopy(doc));
	}

	/** 注入 Task/transformAllParam/{taskId} 获取失败（GET 返回 200 + 空 data）：
	 *  模拟 TM 下发任务配置缺失，引擎 HazelcastTaskService.engineTransformSchema 拿到 null
	 *  → transformerWsMessageDto.getOptions() NPE → 抛 TASK_FAILED_TO_LOAD_TABLE_STRUCTURE
	 *  → startTask 同步阶段失败 → 任务落 runError。
	 *  <p>注意不能用 HTTP 500：RestException 会被引擎识别为 TmUnavailableException
	 *  （TM 不可用分支只告警不置 runError，任务停在 running 等待恢复）。 */
	public void failTransformAllParam(String taskId) {
		failedTransformAllParams.add(taskId);
	}

	/** 返回指定任务自启动以来收到的全部 attrs.milestone 上报快照（按时间先后深拷贝） */
	public List<Map<String, Object>> getMilestoneSnapshots(String taskId) {
		List<Map<String, Object>> list = milestoneSnapshots.get(taskId);
		if (list == null) {
			return Collections.emptyList();
		}
		List<Map<String, Object>> copy = new ArrayList<>();
		synchronized (list) {
			for (Map<String, Object> snap : list) {
				copy.add(deepCopy(snap));
			}
		}
		return copy;
	}

	/** 返回指定任务最近一次上报的 attrs.milestone 快照（无则返回 null） */
	public Map<String, Object> getLatestMilestone(String taskId) {
		List<Map<String, Object>> snaps = getMilestoneSnapshots(taskId);
		return snaps.isEmpty() ? null : snaps.get(snaps.size() - 1);
	}

	/** 清空指定连接已记录的模型上报历史 */
	public void clearReportedSchemaTables(String connectionId) {
		reportedSchemaTables.remove(connectionId);
		partialSchemaUpdateCounts.remove(connectionId);
	}

	/** 返回 LoadSchemaRunner 上报给指定连接的 schema.tables 表名列表（按上报顺序） */
	public List<String> getReportedSchemaTables(String connectionId) {
		List<String> list = reportedSchemaTables.get(connectionId);
		if (list == null) {
			return Collections.emptyList();
		}
		synchronized (list) {
			return new ArrayList<>(list);
		}
	}

	/** 返回指定连接收到 Connections/update-partial-schema 的次数 */
	public int getPartialSchemaUpdateCount(String connectionId) {
		return partialSchemaUpdateCounts.getOrDefault(connectionId, 0);
	}

	/** 返回指定任务累计上报的全部 {@code Task/syncProgress} 快照（按到达顺序），用于验证 {@code streamOffset} 推进。 */
	public List<Map<String, Object>> getSyncProgressHistory(String taskId) {
		List<Map<String, Object>> list = syncProgressHistory.get(taskId);
		if (list == null) {
			return Collections.emptyList();
		}
		synchronized (list) {
			return new ArrayList<>(list);
		}
	}

	/** 查询引擎写入 {@code MonitoringLogs} 集合的日志文档（按 taskId 过滤，taskId 为 null 时返回全部）。 */
	public List<Map<String, Object>> getMonitoringLogs(String taskId) {
		List<Map<String, Object>> all = find("MonitoringLogs");
		if (taskId == null) {
			return all;
		}
		List<Map<String, Object>> filtered = new ArrayList<>();
		for (Map<String, Object> doc : all) {
			if (taskId.equals(String.valueOf(doc.get("taskId")))) {
				filtered.add(doc);
			}
		}
		return filtered;
	}

	/** 查询引擎上报的指标样本（{@code AgentMeasurementV2}，按 taskId 过滤）。 */
	public List<Map<String, Object>> getMeasurements(String taskId) {
		List<Map<String, Object>> all = find("AgentMeasurementV2");
		if (taskId == null) {
			return all;
		}
		List<Map<String, Object>> filtered = new ArrayList<>();
		for (Map<String, Object> doc : all) {
			Object tags = doc.get("tags");
			if (taskId.equals(String.valueOf(doc.get("taskId")))
					|| (tags instanceof Map<?, ?> m && taskId.equals(String.valueOf(m.get("taskId"))))) {
				filtered.add(doc);
			}
		}
		return filtered;
	}

	/** 查询引擎写入目标任务的 {@code errorEvents} 列表（服务 {@code ENG-04-08} / {@code ENG-03-11}）。 */
	@SuppressWarnings("unchecked")
	public List<Map<String, Object>> getErrorEvents(String taskId) {
		Map<String, Object> task = findById("Task", taskId);
		if (task == null) {
			return Collections.emptyList();
		}
		Object raw = task.get("errorEvents");
		if (raw instanceof List<?> list) {
			List<Map<String, Object>> result = new ArrayList<>();
			for (Object item : list) {
				if (item instanceof Map<?, ?> m) {
					result.add((Map<String, Object>) m);
				}
			}
			return result;
		}
		return Collections.emptyList();
	}

	/** 查询引擎上报的告警文档（{@code AlarmInfo}，按 taskId 过滤）。 */
	public List<Map<String, Object>> getAlarms(String taskId) {
		List<Map<String, Object>> all = find("AlarmInfo");
		if (taskId == null) {
			return all;
		}
		List<Map<String, Object>> filtered = new ArrayList<>();
		for (Map<String, Object> doc : all) {
			if (taskId.equals(String.valueOf(doc.get("taskId")))) {
				filtered.add(doc);
			}
		}
		return filtered;
	}

	/** 返回指定任务通过 {@code POST task/{taskId}/skip-error-table} 上报的错误表记录（按 sourceTable 索引深拷贝）。 */
	public Map<String, Map<String, Object>> getSkippedErrorTables(String taskId) {
		synchronized (storeLock) {
			Map<String, Map<String, Object>> byTable = skipErrorTables.get(taskId);
			if (byTable == null || byTable.isEmpty()) {
				return Collections.emptyMap();
			}
			Map<String, Map<String, Object>> copy = new LinkedHashMap<>();
			byTable.forEach((k, v) -> copy.put(k, deepCopy(v)));
			return copy;
		}
	}

	/** 设置指定任务某张错误表的状态（如 {@code "RECOVERING"} / {@code "SKIPPED"}，对齐 TM {@code changeTable2Recovering}）。 */
	public void setSkipErrorTableStatus(String taskId, String sourceTable, String status) {
		synchronized (storeLock) {
			Map<String, Map<String, Object>> byTable =
					skipErrorTables.computeIfAbsent(taskId, k -> new LinkedHashMap<>());
			Map<String, Object> record = byTable.computeIfAbsent(sourceTable, k -> {
				Map<String, Object> m = new LinkedHashMap<>();
				m.put("taskId", taskId);
				m.put("sourceTable", sourceTable);
				m.put("targetTable", sourceTable);
				return m;
			});
			record.put("status", status);
		}
	}

	/** 返回指定任务通过 {@code POST task/{taskId}/skip-error-table-recovered} 上报的恢复表名批次。 */
	public List<List<String>> getRecoveredTableRequests(String taskId) {
		synchronized (storeLock) {
			List<List<String>> list = recoveredTableRequests.get(taskId);
			if (list == null) {
				return Collections.emptyList();
			}
			List<List<String>> copy = new ArrayList<>(list.size());
			for (List<String> item : list) {
				copy.add(new ArrayList<>(item));
			}
			return copy;
		}
	}

	/** 返回指定任务经 {@code MilestoneAspectTask#taskRetryAlarm} 上报的 {@code retryTimes} 序列。 */
	public List<Long> getRetryAlarmUpdates(String taskId) {
		List<Long> list = retryAlarmUpdates.get(taskId);
		if (list == null) {
			return Collections.emptyList();
		}
		synchronized (list) {
			return new ArrayList<>(list);
		}
	}

	/** 查询引擎通过 {@code POST alarm/task-alerts} 上报的数据完整性风险告警（服务 {@code TAP-12467} / {@code ENG-03-11}）。 */
	public List<Map<String, Object>> getTaskAlerts(String taskId) {
		List<Map<String, Object>> all = find("TaskAlerts");
		if (taskId == null) {
			return all;
		}
		List<Map<String, Object>> filtered = new ArrayList<>();
		for (Map<String, Object> doc : all) {
			if (taskId.equals(String.valueOf(doc.get("taskId")))) {
				filtered.add(doc);
			}
		}
		return filtered;
	}

	/** 查询引擎上报的内嵌增量校验结果（{@code TaskInspectResults}，按 taskId 过滤）。 */
	public List<Map<String, Object>> getTaskInspectResults(String taskId) {
		List<Map<String, Object>> all = find("TaskInspectResults");
		if (taskId == null) {
			return all;
		}
		List<Map<String, Object>> filtered = new ArrayList<>();
		for (Map<String, Object> doc : all) {
			if (taskId.equals(String.valueOf(doc.get("taskId")))) {
				filtered.add(doc);
			}
		}
		return filtered;
	}

	/** 注册/更新 {@code ExternalStorage} 真实 MongoDB 外存文档（服务共享挖掘、共享缓存与合并缓存测试）。 */
	public void registerExternalStorage(String storageIdHex, String mongoUri) {
		Map<String, Object> doc = new LinkedHashMap<>();
		doc.put("_id", storageIdHex);
		doc.put("id", storageIdHex);
		doc.put("name", "Tapdata MongoDB External Storage");
		doc.put("type", "mongodb");
		doc.put("defaultStorage", true);
		doc.put("uri", mongoUri);
		doc.put("canEdit", false);
		doc.put("canDelete", false);
		upsert("ExternalStorage", doc);
	}

	/**
	 * 启用并获取内置限速控制面模拟器（覆盖 {@code AgentThrottleSyncClient} 全部 6 个端点，服务 {@code ENG-11} / {@code TAP-13355}）。
	 */
	public ThrottleMock enableThrottleMock() {
		ThrottleMock mock = new ThrottleMock();
		registerCustomEndpoint("POST", "agent-throttle/capabilities", (m, r, q, body) -> {
			mock.capabilitiesRequests.add(utf8(body));
			return utf8Bytes("{\"code\":\"ok\",\"data\":{\"accepted\":true}}");
		});
		registerCustomEndpoint("GET", "agent-throttle/delta", (m, r, q, body) -> utf8Bytes(mock.deltaResponseJson));
		registerCustomEndpoint("POST", "agent-throttle/receipts", (m, r, q, body) -> {
			mock.receipts.add(utf8(body));
			return utf8Bytes("{\"code\":\"ok\",\"data\":{\"accepted\":true}}");
		});
		registerCustomEndpoint("POST", "agent-throttle/telemetry", (m, r, q, body) -> {
			mock.telemetry.add(utf8(body));
			return utf8Bytes("{\"code\":\"ok\",\"data\":{\"accepted\":true}}");
		});
		registerCustomEndpoint("POST", "agent-throttle/stop-evidence", (m, r, q, body) -> {
			mock.stopEvidences.add(utf8(body));
			return utf8Bytes("{\"code\":\"ok\",\"data\":{\"accepted\":true}}");
		});
		registerCustomEndpoint("POST", "agent-throttle/resume-authorize", (m, r, q, body) -> {
			mock.resumeAuthorizeRequests.add(utf8(body));
			return utf8Bytes(mock.resumeAuthorizeResponseJson);
		});
		return mock;
	}

	private static String utf8(byte[] bytes) {
		return bytes == null ? "" : new String(bytes, StandardCharsets.UTF_8);
	}

	private static byte[] utf8Bytes(String s) {
		return (s == null ? "" : s).getBytes(StandardCharsets.UTF_8);
	}

	/** 内置限速控制面桩（记录回执/遥测/停机证据并可编程响应 delta 与 resume-authorize）。 */
	public static final class ThrottleMock {
		private final List<String> capabilitiesRequests = Collections.synchronizedList(new ArrayList<>());
		private final List<String> receipts = Collections.synchronizedList(new ArrayList<>());
		private final List<String> telemetry = Collections.synchronizedList(new ArrayList<>());
		private final List<String> stopEvidences = Collections.synchronizedList(new ArrayList<>());
		private final List<String> resumeAuthorizeRequests = Collections.synchronizedList(new ArrayList<>());
		private volatile String deltaResponseJson = "{\"code\":\"ok\",\"data\":{\"deltaSeq\":0,\"items\":[]}}";
		private volatile String resumeAuthorizeResponseJson = "{\"code\":\"ok\",\"data\":{\"allowed\":true,\"runEpoch\":1,\"retryable\":false}}";

		public ThrottleMock setDeltaResponseJson(String json) {
			this.deltaResponseJson = json;
			return this;
		}

		public ThrottleMock setResumeAuthorizeResponseJson(String json) {
			this.resumeAuthorizeResponseJson = json;
			return this;
		}

		public List<String> capabilitiesRequests() {
			return List.copyOf(capabilitiesRequests);
		}

		public List<String> receipts() {
			return List.copyOf(receipts);
		}

		public List<String> telemetry() {
			return List.copyOf(telemetry);
		}

		public List<String> stopEvidences() {
			return List.copyOf(stopEvidences);
		}

		public List<String> resumeAuthorizeRequests() {
			return List.copyOf(resumeAuthorizeRequests);
		}
	}

	/** 注入按路径前缀触发的 HTTP 故障（如模拟 TM 返回 500 触发引擎退避/落盘补报）。 */
	public void injectHttpFault(String resourcePrefix, int statusCode, int hits) {
		injectedHttpFaults.put(resourcePrefix, new HttpFaultRule(statusCode, new java.util.concurrent.atomic.AtomicInteger(hits)));
	}

	public void clearHttpFaults() {
		injectedHttpFaults.clear();
	}

	/** 注册自定义协议端点处理器（同 method+prefix 覆盖旧规则，杜绝旧路由遮蔽新注入路由）。 */
	public void registerCustomEndpoint(String method, String resourcePrefix, CustomEndpointHandler handler) {
		customEndpoints.removeIf(r -> r.method().equalsIgnoreCase(method) && r.resourcePrefix().equals(resourcePrefix));
		customEndpoints.add(0, new CustomEndpointRule(method, resourcePrefix, handler));
	}

	public void clearCustomEndpoints() {
		customEndpoints.clear();
	}

	/** 主动断开所有已连接引擎的 WS 会话（测试引擎断连切 HTTP 轮询与重连对账）。 */
	public void disconnectAllAgents() {
		for (Map.Entry<String, WebSocketChannel> entry : wsChannels.entrySet()) {
			try {
				WebSockets.sendClose(new CloseMessage(CloseMessage.GOING_AWAY, "mock-tm-disconnect"), entry.getValue(), null);
			} catch (Exception ignored) {
				// ignore
			}
		}
		wsChannels.clear();
	}

	/** 读取集合当前全部文档（深拷贝快照，线程安全） */
	public List<Map<String, Object>> find(String collection) {
		synchronized (storeLock) {
			List<Map<String, Object>> list = collections.get(collection);
			if (list == null) {
				return Collections.emptyList();
			}
			List<Map<String, Object>> copy = new ArrayList<>(list.size());
			for (Map<String, Object> doc : list) {
				copy.add(deepCopy(doc));
			}
			return copy;
		}
	}

	/** 按 _id 读取单条文档 */
	public Map<String, Object> findById(String collection, String id) {
		for (Map<String, Object> doc : find(collection)) {
			Object docId = doc.get("_id");
			if (id.equals(String.valueOf(docId))) {
				return doc;
			}
		}
		return null;
	}

	/** 按条件读取（简易等值匹配） */
	public List<Map<String, Object>> find(String collection, Map<String, Object> where) {
		List<Map<String, Object>> result = new ArrayList<>();
		for (Map<String, Object> doc : find(collection)) {
			if (matches(where, doc)) {
				result.add(doc);
			}
		}
		return result;
	}

	// ==================== HTTP 处理 ====================

	/** 根 handler：WebSocket 升级请求（引擎 ManagementWebsocketHandler 连 /ws/agent）交给 WS 握手，
	 *  其余（/api/ 开头的 REST 代理）走 HTTP 处理 */
	private HttpHandler rootHandler() {
		HttpHandler webSocketHandler = new WebSocketProtocolHandshakeHandler(this::onWsConnect);
		return exchange -> {
			if (isWebSocketUpgrade(exchange)) {
				webSocketHandler.handleRequest(exchange);
			} else {
				handleHttp(exchange);
			}
		};
	}

	private boolean isWebSocketUpgrade(HttpServerExchange exchange) {
		io.undertow.util.HeaderValues upgrade = exchange.getRequestHeaders().get(Headers.UPGRADE);
		if (upgrade == null) {
			return false;
		}
		for (String value : upgrade) {
			if ("websocket".equalsIgnoreCase(value)) {
				return true;
			}
		}
		return false;
	}

	private void handleHttp(HttpServerExchange exchange) {
		// 阻塞式读写（读请求体）不能在 Undertow IO 线程执行：先派发到 worker 线程
		if (exchange.isInIoThread()) {
			exchange.dispatch(this::handleHttp);
			return;
		}
		exchange.startBlocking();
		try {
			String path = exchange.getRequestPath();
			// 去掉 /api/ 前缀
			String resource = path;
			if (resource.startsWith("/api/")) {
				resource = resource.substring("/api/".length());
			} else if (resource.startsWith("/api")) {
				resource = resource.substring("/api".length());
			}
			Map<String, String> query = parseQuery(exchange.getQueryString());
			byte[] body = readBody(exchange);

			String method = exchange.getRequestMethod().toString();
			// 故障注入拦截：命中前缀且剩余次数 > 0 时直接返回注入 HTTP 状态码
			Integer injectedStatus = consumeInjectedFault(resource);
			if (injectedStatus != null) {
				byte[] faultResp = error(injectedStatus, "MockTM injected HTTP fault: " + injectedStatus);
				exchange.getResponseHeaders().put(Headers.CONTENT_TYPE, "application/json");
				exchange.setStatusCode(injectedStatus);
				exchange.getResponseSender().send(ByteBuffer.wrap(faultResp));
				return;
			}
			// 自定义协议端点优先拦截
			byte[] response = tryCustomEndpoints(method, resource, query, body);
			if (response == null) {
				if ("GET".equals(method)) {
					response = handleGet(resource, query);
				} else if ("POST".equals(method)) {
					response = handlePost(resource, query, body);
				} else if ("DELETE".equals(method)) {
					response = handleDelete(resource, query);
				} else {
					response = error(405, "Method not supported: " + method);
				}
			}
			if (LOG_REQUESTS) {
				if (resource.startsWith("pdk/jar")) {
					// 二进制响应不打印内容，只打长度
					System.out.println("[MockTM] " + method + " " + resource + " -> " + response.length + " bytes");
				} else {
					String respStr = new String(response, StandardCharsets.UTF_8);
					// transformAllParam 响应含完整模型，放大截断长度便于排查模型加载
					int maxLen = resource.contains("transformAllParam") ? 6000 : 300;
					System.out.println("[MockTM] " + method + " " + resource + (query.isEmpty() ? "" : " ?" + exchange.getQueryString())
							+ " -> " + respStr.replaceAll("\\s+", " ").substring(0, Math.min(maxLen, respStr.length())));
				}
			}
			// pdk/jar 下载返回 jar 二进制流，其余统一 JSON（引擎按 Content-Type 选择响应转换器）
			exchange.getResponseHeaders().put(Headers.CONTENT_TYPE,
					resource.startsWith("pdk/jar") ? "application/octet-stream" : "application/json");
			exchange.setStatusCode(200);
			exchange.getResponseSender().send(ByteBuffer.wrap(response));
		} catch (BadRequestException e) {
			System.err.println("[MockTM] 400 Bad Request " + exchange.getRequestMethod() + " " + exchange.getRequestPath()
					+ ": " + e.getMessage());
			byte[] response = error(400, e.getMessage());
			try {
				exchange.getResponseHeaders().put(Headers.CONTENT_TYPE, "application/json");
				exchange.setStatusCode(400);
				exchange.getResponseSender().send(ByteBuffer.wrap(response));
			} catch (Exception ignore) {
			}
		} catch (Exception e) {
			byte[] response = error(500, "MockTM internal error: " + e.getMessage());
			try {
				exchange.getResponseHeaders().put(Headers.CONTENT_TYPE, "application/json");
				exchange.setStatusCode(500);
				exchange.getResponseSender().send(ByteBuffer.wrap(response));
			} catch (Exception ignore) {
			}
		}
	}

	// ==================== WebSocket（引擎 ManagementWebsocketHandler 经 /ws/agent 连接） ====================

	/**
	 * WS 握手完成回调：按握手 query 的 agentId 登记会话。此后引擎的心跳 ping 与事件上报都从该连接到达，
	 * MockTM 对心跳 ping 回 pong（与真实 TM PingHandler 语义一致，见 {@link #sendPong}），
	 * 其余消息仅记录供测试断言（引擎上报不依赖 TM 回执，保持安静不干扰任务流程）。
	 */
	private void onWsConnect(WebSocketHttpExchange exchange, WebSocketChannel channel) {
		Map<String, String> params = parseQuery(exchange.getQueryString());
		String agentId = params.getOrDefault("agentId", "unknown");
		WebSocketChannel previous = wsChannels.put(agentId, channel);
		if (previous != null && previous != channel) {
			// 同一 agent 重连（引擎触发 reconnect 时会先释放旧连接）：关闭旧连接避免双会话
			WebSockets.sendClose(new CloseMessage(CloseMessage.NORMAL_CLOSURE, "replaced by new connection"), previous, null);
		}
		System.out.println("[MockTM] WebSocket connected: agentId=" + agentId
				+ ("unknown".equals(agentId) ? "?" + exchange.getQueryString() : ""));
		channel.getReceiveSetter().set(new AbstractReceiveListener() {
			@Override
			protected void onFullTextMessage(WebSocketChannel ch, BufferedTextMessage message) {
				handleWsText(agentId, ch, message.getData());
			}

			@Override
			protected void onCloseMessage(CloseMessage closeMessage, WebSocketChannel ch) {
				wsChannels.remove(agentId, ch);
				System.out.println("[MockTM] WebSocket closed: agentId=" + agentId + ", code=" + closeMessage.getCode());
			}

			@Override
			protected void onError(WebSocketChannel ch, Throwable error) {
				wsChannels.remove(agentId, ch);
				System.out.println("[MockTM] WebSocket error from agent " + agentId + ": " + error);
			}
		});
		channel.resumeReceives();
	}

	/** 处理引擎经 WS 发来的文本消息：ping 回 pong（保持心跳健康），其余仅记录 */
	private void handleWsText(String agentId, WebSocketChannel channel, String text) {
		wsReceivedMessages.add(text);
		String logText = text.length() > 300 ? text.substring(0, 300) + "..." : text;
		System.out.println("[MockTM][ws] from " + agentId + ": " + logText);
		try {
			JsonNode event = objectMapper.readTree(text);
			if ("ping".equals(event.path("type").asText())) {
				sendPong(channel, event);
			}
		} catch (JsonProcessingException ignore) {
			// 非 JSON 文本仅记录
		}
	}

	/**
	 * 回 pong：信封与真实 TM 一致（{@code {code:ok, data:pingDto, type:pong}}），data 回显 ping 的
	 * pingId/pingType 并置 pingResult=OK（枚举序列化值）。引擎 PongHandler.handleResponse 按
	 * data.pingId 匹配、data.pingResult 判定，不回 pong 会让引擎连续 2 次心跳失败触发断线重连。
	 */
	private void sendPong(WebSocketChannel channel, JsonNode pingEvent) {
		JsonNode data = pingEvent.path("data");
		Map<String, Object> pongData = new LinkedHashMap<>();
		pongData.put("pingId", data.path("pingId").asText(null));
		pongData.put("pingType", data.path("pingType").asText("WEBSOCKET_HEALTH"));
		pongData.put("pingResult", "OK");
		try {
			String json = objectMapper.writeValueAsString(okWs("pong", pongData));
			WebSockets.sendText(json, channel, null);
		} catch (JsonProcessingException e) {
			System.out.println("[MockTM][ws] serialize pong failed: " + e.getMessage());
		}
	}

	/** 与 TM WebSocketResult 相同的回执信封：{code: ok, data, type} */
	private Map<String, Object> okWs(String type, Object data) {
		Map<String, Object> resp = new LinkedHashMap<>();
		resp.put("code", SUCCESS_CODE);
		if (data != null) {
			resp.put("data", data);
		}
		resp.put("type", type);
		return resp;
	}

	// ---- WebSocket 测试辅助 API ----

	/**
	 * 向指定 agent 的 WebSocket 连接推送文本消息（模拟 TM 主动下发，如 dataSync START/STOP 消息，
	 * 格式见 {@code {type:"pipe", data:{type:"dataSync", taskId, opType:"START|STOP"}}}）。
	 *
	 * @return 是否已发送（该 agent 无活动连接时返回 false，调用方应回退 HTTP 轮询路径）
	 */
	public boolean sendToAgent(String agentId, String jsonText) {
		WebSocketChannel channel = wsChannels.get(agentId);
		if (channel == null || !channel.isOpen()) {
			System.out.println("[MockTM][ws] no open session for agent " + agentId + ", drop message: " + jsonText);
			return false;
		}
		WebSockets.sendText(jsonText, channel, null);
		System.out.println("[MockTM][ws] to " + agentId + ": " + jsonText);
		return true;
	}

	/** 当前已建立 WebSocket 连接的 agentId 集合（引擎心跳正常时包含 EngineRuntime 的 instanceNo） */
	public Set<String> getWsConnectedAgentIds() {
		return new HashSet<>(wsChannels.keySet());
	}

	/** 引擎经 WebSocket 上报的消息数（含心跳 ping），供测试等待/断言 */
	public int getWsMessageCount() {
		return wsReceivedMessages.size();
	}

	/** 取最近 count 条引擎上报的 WS 消息原文（最早的在前面；count<=0 返回全部） */
	public List<String> getWsMessages(int count) {
		List<String> all = new ArrayList<>(wsReceivedMessages);
		if (count <= 0 || count >= all.size()) {
			return all;
		}
		return new ArrayList<>(all.subList(all.size() - count, all.size()));
	}

	// ==================== GET ====================

	private byte[] handleGet(String resource, Map<String, String> query) throws IOException {
		if ("users/generatetoken".equals(resource)) {
			return error(404, "generatetoken requires POST");
		}
		if (resource.startsWith("user/") || resource.startsWith("users/")) {
			// 登录后引擎按 users/{userId} 查 User（login 中 new StringBuilder("users").append("/")）
			String coll = resource.startsWith("users/") ? "users" : "user";
			String uid = resource.substring(resource.indexOf('/') + 1);
			Map<String, Object> doc = findById(coll, uid);
			if (doc == null && !"user".equals(coll)) {
				doc = findById("user", uid);
			}
			return ok(doc);
		}
		if (resource.startsWith("pdk/jar/v2")) {
			return handlePdkJarDownload(query);
		}
		// pdk/checkMd5/v3：引擎 PdkUtil.reDownloadIfNeed 下载后校验本地 jar 的 md5，
		// 与本端提供的 jar md5 一致则无需重下；不一致会删除本地 jar 重下（最多 3 轮）。
		// 返回与 PdkSourceUtils.getFileMD5 相同格式的 md5（BigInteger(1, digest).toString(16)）
		if (resource.startsWith("pdk/checkMd5")) {
			byte[] synthetic = resolveSyntheticJar(query);
			if (synthetic != null) {
				return ok(bytesMd5(synthetic));
			}
			File jar = resolveConnectorJar(query);
			return jar == null ? ok(null) : ok(fileMd5(jar));
		}
		String[] parts = resource.split("/", 2);
		String collection = parts[0];
		String sub = parts.length > 1 ? parts[1] : null;

		// task/{taskId}/skip-error-table-status：SkipErrorTableStorage#getAllTableStatus
		if (("task".equals(collection) || "Task".equals(collection))
				&& sub != null && sub.endsWith("/skip-error-table-status")) {
			String taskId = sub.substring(0, sub.length() - "/skip-error-table-status".length());
			List<Map<String, Object>> statuses = new ArrayList<>();
			synchronized (storeLock) {
				Map<String, Map<String, Object>> byTable = skipErrorTables.get(taskId);
				if (byTable != null) {
					for (Map<String, Object> rec : byTable.values()) {
						Map<String, Object> vo = new LinkedHashMap<>();
						vo.put("sourceTable", rec.get("sourceTable"));
						vo.put("status", rec.get("status"));
						statuses.add(vo);
					}
				}
			}
			return ok(statuses);
		}

		// {collection}/count
		if ("count".equals(sub)) {
			JsonNode where = parseCollectionWhere(query);
			long count = find(collection).stream().filter(doc -> matches(where, doc)).count();
			return ok(Collections.singletonMap("count", count));
		}
		// {collection}/transformAllParam/{taskId}
		if (sub != null && sub.startsWith("transformAllParam/")) {
			String taskId = sub.substring("transformAllParam/".length());
			if (failedTransformAllParams.contains(taskId)) {
				// 返回 200 + 空 data（跳过下方回退逻辑）：引擎 findOne 得到 null → 模型加载 NPE → runError
				return ok(null);
			}
			Map<String, Object> doc = transformAllParams.get(taskId);
			if (doc == null) {
				// 兼容：回退到集合内以 _id/id 存储的文档
				doc = findById(collection, taskId);
				if (doc == null) {
					for (Map<String, Object> d : find(collection)) {
						if (taskId.equals(String.valueOf(d.get("id")))) {
							doc = d;
							break;
						}
					}
				}
			}
			return ok(doc);
		}
		// {collection}/pdkHash/{pdkHash}
		if (sub != null && sub.startsWith("pdkHash/")) {
			String pdkHash = sub.substring("pdkHash/".length());
			for (Map<String, Object> doc : find(collection)) {
				if (pdkHash.equals(String.valueOf(doc.get("pdkHash")))) {
					return ok(doc);
				}
			}
			return ok(null);
		}
		// Task/byCacheName/{cacheName}：共享缓存冷读/改键时 AbstractCacheService#loadCacheTaskFromTm 按缓存名拉取最新 mem_cache 任务配置
		if ("Task".equals(collection) && sub != null && sub.startsWith("byCacheName/")) {
			String rawName = sub.substring("byCacheName/".length());
			String targetCacheName = java.net.URLDecoder.decode(rawName, StandardCharsets.UTF_8);
			Map<String, Object> matched = null;
			for (Map<String, Object> doc : find("Task")) {
				if (!"mem_cache".equals(String.valueOf(doc.get("syncType")))) {
					continue;
				}
				Object dagObj = doc.get("dag");
				if (!(dagObj instanceof Map<?, ?> dagMap)) {
					continue;
				}
				Object nodesObj = dagMap.get("nodes");
				if (!(nodesObj instanceof List<?> nodes)) {
					continue;
				}
				for (Object nodeObj : nodes) {
					if (nodeObj instanceof Map<?, ?> nodeMap
							&& targetCacheName.equals(String.valueOf(nodeMap.get("cacheName")))) {
						matched = doc;
					}
				}
			}
			return ok(matched);
		}
		// MetadataInstances/node/tableMap：TapTableUtil.getTableNameQualifiedNameMap(nodeId) 精确查询
		if ("MetadataInstances".equals(collection) && "node/tableMap".equals(sub)) {
			JsonNode where = parseCollectionWhere(query);
			List<Map<String, Object>> docs = find("MetadataInstances/node/tableMap").stream()
					.filter(doc -> matches(where, doc))
					.collect(java.util.stream.Collectors.toList());
			if (docs.isEmpty()) {
				return ok(Collections.emptyMap());
			}
			Object tableMap = docs.get(0).get("tableMap");
			return ok(tableMap instanceof Map<?, ?> ? tableMap : Collections.emptyMap());
		}
		// MetadataInstances/tapTables：TapTableUtil.getTapTableByConnectionId / TapTableMap.findSchema 精确查询
		if ("MetadataInstances".equals(collection) && "tapTables".equals(sub)) {
			JsonNode where = parseCollectionWhere(query);
			List<Map<String, Object>> docs = find("MetadataInstances/tapTables").stream()
					.filter(doc -> matches(where, doc))
					.collect(java.util.stream.Collectors.toList());
			if (docs.isEmpty()) {
				return ok(null);
			}
			Object tapTable = docs.get(0).get("tapTable");
			return ok(tapTable != null ? tapTable : docs.get(0));
		}
		// {collection}/health：心跳集合查询（独立存储于 collection + "/health"）
		if ("health".equals(sub)) {
			List<Map<String, Object>> docs = queryCollection(collection + "/health", query);
			return ok(docs);
		}
		// HazelcastPersistence：引擎状态存储（httptm → HttpTMIMap）的 find/findOne 查询。
		// 查询参数为 filter（嵌套结构 {"where":"{...inner json...}"}，HttpTMIMap.filterQuery 构造），
		// find 响应需 data.items 列表、findOne 响应 data 为单文档（HttpTMIMap 按 ResponseBody 解析）
		if ("HazelcastPersistence".equals(collection) && (sub == null || "findOne".equals(sub))) {
			JsonNode where = parseFilterWhere(query);
			List<Map<String, Object>> docs = find(collection).stream()
					.filter(doc -> matches(where, doc))
					.collect(java.util.stream.Collectors.toList());
			if ("findOne".equals(sub)) {
				return ok(docs.isEmpty() ? null : docs.get(0));
			}
			return ok(Collections.singletonMap("items", docs));
		}
		// {collection}/{id}
		if (sub != null && !sub.isEmpty() && !sub.contains("/")) {
			Map<String, Object> doc = findById(collection, sub);
			return ok(doc);
		}

		// 通用列表查询
		List<Map<String, Object>> docs = queryCollection(collection, query);
		return ok(docs);
	}

	private List<Map<String, Object>> queryCollection(String collection, Map<String, String> query) throws IOException {
		JsonNode where = parseCollectionWhere(query);
		JsonNode filter = parseFilter(query.get("filter"));
		List<Map<String, Object>> docs = find(collection).stream()
				.filter(doc -> matches(where, doc))
				.sorted(comparator(filter))
				.collect(java.util.stream.Collectors.toList());
		// 分页
		JsonNode limitNode = filter != null ? filter.get("limit") : null;
		JsonNode skipNode = filter != null ? filter.get("skip") : null;
		int skip = skipNode != null ? skipNode.asInt() : 0;
		int limit = limitNode != null ? limitNode.asInt() : Integer.MAX_VALUE;
		if (skip > 0) {
			docs = skip >= docs.size() ? new ArrayList<>() : new ArrayList<>(docs.subList(skip, docs.size()));
		}
		if (limit < docs.size()) {
			docs = new ArrayList<>(docs.subList(0, limit));
		}
		return docs;
	}

	private Comparator<Map<String, Object>> comparator(JsonNode filter) {
		if (filter == null || !filter.has("order")) {
			return (a, b) -> 0;
		}
		JsonNode order = filter.get("order");
		List<Comparator<Map<String, Object>>> comparators = new ArrayList<>();
		for (JsonNode o : order) {
			String spec = o.asText().trim();
			boolean asc = !spec.toUpperCase().endsWith("DESC");
			String field = spec.replaceAll("\\s+(ASC|DESC)$", "").trim();
			comparators.add((a, b) -> {
				Object va = getByPath(a, field);
				Object vb = getByPath(b, field);
				int cmp = compareValues(va, vb);
				return asc ? cmp : -cmp;
			});
		}
		return (a, b) -> {
			for (Comparator<Map<String, Object>> c : comparators) {
				int r = c.compare(a, b);
				if (r != 0) {
					return r;
				}
			}
			return 0;
		};
	}

	@SuppressWarnings({"unchecked", "rawtypes"})
	private int compareValues(Object a, Object b) {
		if (a == null && b == null) {
			return 0;
		}
		if (a == null) {
			return -1;
		}
		if (b == null) {
			return 1;
		}
		if (a instanceof Number && b instanceof Number) {
			return Double.compare(((Number) a).doubleValue(), ((Number) b).doubleValue());
		}
		if (a instanceof Comparable && a.getClass().isInstance(b)) {
			return ((Comparable) a).compareTo(b);
		}
		return String.valueOf(a).compareTo(String.valueOf(b));
	}

	// ==================== POST ====================

	private byte[] handlePost(String resource, Map<String, String> query, byte[] body) throws IOException {
		// 登录
		if ("users/generatetoken".equals(resource)) {
			return handleLogin(body);
		}
		String[] parts = resource.split("/", 2);
		String collection = parts[0];
		String sub = parts.length > 1 ? parts[1] : null;

		// task/{taskId}/skip-error-table-status：SkipErrorTableStorage#getAllTableStatus
		if (("task".equals(collection) || "Task".equals(collection))
				&& sub != null && sub.endsWith("/skip-error-table-status")) {
			String taskId = sub.substring(0, sub.length() - "/skip-error-table-status".length());
			List<Map<String, Object>> statuses = new ArrayList<>();
			synchronized (storeLock) {
				Map<String, Map<String, Object>> byTable = skipErrorTables.get(taskId);
				if (byTable != null) {
					for (Map<String, Object> rec : byTable.values()) {
						Map<String, Object> vo = new LinkedHashMap<>();
						vo.put("sourceTable", rec.get("sourceTable"));
						vo.put("status", rec.get("status"));
						statuses.add(vo);
					}
				}
			}
			return ok(statuses);
		}

		// Workers/singleton-lock（含 /upsertWithWhere 子路径）：对齐 WorkerController:492-530 原子校验旧 tag/超时/force/startTime
		if (sub != null && ("singleton-lock".equals(sub) || sub.startsWith("singleton-lock/"))) {
			JsonNode where = parseWhere(query);
			JsonNode update = parseJson(body);
			synchronized (storeLock) {
				if (where != null && update != null) {
					String processId = where.has("process_id") ? where.get("process_id").asText() : null;
					String workerType = where.has("worker_type") ? where.get("worker_type").asText() : "connector";
					String checkLock = where.has("singletonLock") && !where.get("singletonLock").isNull()
							? where.get("singletonLock").asText() : "";
					String nextLock = update.has("singletonLock") && !update.get("singletonLock").isNull()
							? update.get("singletonLock").asText() : "";
					List<Map<String, Object>> workers = collections.computeIfAbsent("Workers", k -> new ArrayList<>());
					Map<String, Object> oldWorker = null;
					for (Map<String, Object> w : workers) {
						if (Objects.equals(processId, w.get("process_id"))
								&& Objects.equals(workerType, w.get("worker_type"))) {
							oldWorker = w;
							break;
						}
					}
					if (oldWorker == null) {
						Map<String, Object> newWorker = new LinkedHashMap<>();
						where.fields().forEachRemaining(e -> setByPath(newWorker, e.getKey(), convertJsonNode(e.getValue())));
						update.fields().forEachRemaining(e -> setByPath(newWorker, e.getKey(), convertJsonNode(e.getValue())));
						newWorker.putIfAbsent("_id", "worker-" + processId + "-" + workerType);
						newWorker.put("startTime", System.currentTimeMillis());
						workers.add(newWorker);
						return okString("ok");
					}
					if (strictSingletonLockTimeoutMs > 0L && !"force".equals(checkLock)) {
						String existingLock = oldWorker.get("singletonLock") == null ? "" : String.valueOf(oldWorker.get("singletonLock"));
						long lastPing = oldWorker.get("ping_time") instanceof Number n ? n.longValue() : 0L;
						boolean timedOut = lastPing <= 0L || (System.currentTimeMillis() - lastPing) > strictSingletonLockTimeoutMs;
						if (!existingLock.isEmpty() && !timedOut && !checkLock.equals(existingLock)) {
							return okString("White agent timeout, where: " + where + ", update: " + nextLock);
						}
					}
					long prevStart = oldWorker.get("startTime") instanceof Number n ? n.longValue() : 0L;
					long nextStart = Math.max(System.currentTimeMillis(), prevStart + 1L);
					oldWorker.put("singletonLock", nextLock);
					oldWorker.put("startTime", nextStart);
					return okString("ok");
				}
			}
			return okString("ok");
		}
		// {collection}/health：心跳集合（WorkerHeatBeatReports insertOne "Workers/health"），同步刷新 Workers.ping_time 并支持严格 tag 校验
		if ("health".equals(sub)) {
			String healthCollection = collection + "/health";
			JsonNode bodyNode = parseJson(body);
			if (bodyNode != null && bodyNode.isObject()) {
				Map<String, Object> doc = objectMapper.convertValue(bodyNode, new com.fasterxml.jackson.core.type.TypeReference<Map<String, Object>>() {
				});
				synchronized (storeLock) {
					if ("Workers".equals(collection)) {
						String processId = doc.get("process_id") != null ? String.valueOf(doc.get("process_id")) : null;
						String workerType = doc.get("worker_type") != null ? String.valueOf(doc.get("worker_type")) : "connector";
						String hbLock = doc.get("singletonLock") != null ? String.valueOf(doc.get("singletonLock")) : "";
						long hbTs = doc.get("worker_date") instanceof Number n ? n.longValue() : System.currentTimeMillis();
						List<Map<String, Object>> workers = collections.computeIfAbsent("Workers", k -> new ArrayList<>());
						for (Map<String, Object> w : workers) {
							if (Objects.equals(processId, w.get("process_id")) && Objects.equals(workerType, w.get("worker_type"))) {
								String activeLock = w.get("singletonLock") != null ? String.valueOf(w.get("singletonLock")) : "";
								if (strictSingletonLockTimeoutMs > 0L && !activeLock.isEmpty() && !hbLock.isEmpty() && !activeLock.equals(hbLock)) {
									return error(400, "STOP_AGENT: singletonLock mismatch for " + processId);
								}
								w.put("ping_time", hbTs);
								w.put("worker_date", hbTs);
								break;
							}
						}
					}
					collections.computeIfAbsent(healthCollection, k -> new ArrayList<>()).add(deepCopy(doc));
				}
				return ok(doc);
			}
			return ok(Collections.emptyList());
		}
		// Connections/update-partial-schema（含 /update 子路径）：LoadSchemaRunner 部分模型刷新前置 CAS 更新
		if ("Connections".equals(collection) && sub != null
				&& ("update-partial-schema".equals(sub) || sub.startsWith("update-partial-schema/"))) {
			JsonNode where = parseWhere(query);
			JsonNode update = parseJson(body);
			return handlePartialSchemaUpdate(where, update);
		}
		// {collection}/update：按 where 更新，返回 {count: n}
		if ("update".equals(sub)) {
			JsonNode where = parseWhere(query);
			JsonNode update = parseJson(body);
			return handleUpdate(collection, where, update, false);
		}
		// {collection}/upsertWithWhere：按 where 更新，无匹配则插入
		if ("upsertWithWhere".equals(sub)) {
			JsonNode where = parseWhere(query);
			JsonNode update = parseJson(body);
			return handleUpdate(collection, where, update, true);
		}
		// Task/syncProgress/{taskId}：引擎 HazelcastTargetPdkBaseNode 每轮 flush 上报全量/增量进度，
		// body = {nodePair: syncProgressJson}（nodePair 如 "[source-db-node, target-db-node]"，
		// value 为 SyncProgress 的 JSON 字符串）。真实 TM 将其持久化到 Task.attrs.syncProgress（供重启时
		// HazelcastDataBaseNode#foundAllSyncProgress 回载断点位点），同时保留顶层 syncProgress 兼容既有查询
		if ("Task".equals(collection) && sub != null && sub.startsWith("syncProgress/")) {
			String taskId = sub.substring("syncProgress/".length());
			String callerAgentId = query.get("agentId");
			Map<String, Object> progress = new LinkedHashMap<>();
			JsonNode bodyNode = parseJson(body);
			if (bodyNode != null && bodyNode.isObject()) {
				bodyNode.fields().forEachRemaining(e -> progress.put(e.getKey(), convertJsonNode(e.getValue())));
			}
			boolean updated = false;
			synchronized (storeLock) {
				for (Map<String, Object> doc : collections.computeIfAbsent(collection, k -> new ArrayList<>())) {
					if (taskId.equals(String.valueOf(doc.get("_id")))) {
						String ownerAgent = doc.get("agentId") != null ? String.valueOf(doc.get("agentId")) : null;
						if (callerAgentId != null && !callerAgentId.isBlank()
								&& ownerAgent != null && !ownerAgent.isBlank()
								&& !callerAgentId.equals(ownerAgent)) {
							return error(409, "Fenced stale syncProgress from agentId=" + callerAgentId + ", owner=" + ownerAgent);
						}
						@SuppressWarnings("unchecked")
						Map<String, Object> existingTop = doc.get("syncProgress") instanceof Map<?, ?> m
								? new LinkedHashMap<>((Map<String, Object>) m)
								: new LinkedHashMap<>();
						existingTop.putAll(progress);
						doc.put("syncProgress", existingTop);

						@SuppressWarnings("unchecked")
						Map<String, Object> attrs = doc.get("attrs") instanceof Map<?, ?> m
								? new LinkedHashMap<>((Map<String, Object>) m)
								: new LinkedHashMap<>();
						@SuppressWarnings("unchecked")
						Map<String, Object> existingAttrSp = attrs.get("syncProgress") instanceof Map<?, ?> m
								? new LinkedHashMap<>((Map<String, Object>) m)
								: new LinkedHashMap<>();
						existingAttrSp.putAll(progress);
						attrs.put("syncProgress", existingAttrSp);
						doc.put("attrs", attrs);
						updated = true;
						break;
					}
				}
			}
			if (!updated) {
				return error(404, "Task not found for syncProgress: " + taskId);
			}
			List<Map<String, Object>> history = syncProgressHistory.computeIfAbsent(taskId, k -> new ArrayList<>());
			synchronized (history) {
				history.add(new LinkedHashMap<>(progress));
			}
			return ok(progress);
		}
		// task/{taskId}/skip-error-table & skip-error-table-recovered：对齐 TaskSkipErrorTableController
		if (("task".equals(collection) || "Task".equals(collection)) && sub != null) {
			if (sub.endsWith("/skip-error-table")) {
				String taskId = sub.substring(0, sub.length() - "/skip-error-table".length());
				JsonNode bodyNode = parseStrictJson(body, "task/" + taskId + "/skip-error-table");
				if (bodyNode == null || !bodyNode.isObject()) {
					throw new BadRequestException("POST task/" + taskId + "/skip-error-table requires a JSON object");
				}
				Map<String, Object> doc = objectMapper.convertValue(
						bodyNode, new com.fasterxml.jackson.core.type.TypeReference<Map<String, Object>>() {});
				doc.put("taskId", taskId);
				doc.put("status", "SKIPPED");
				doc.putIfAbsent("id", UUID.randomUUID().toString().replace("-", ""));
				String srcTable = String.valueOf(doc.get("sourceTable"));
				synchronized (storeLock) {
					skipErrorTables.computeIfAbsent(taskId, k -> new LinkedHashMap<>()).put(srcTable, deepCopy(doc));
				}
				return ok(doc);
			}
			if (sub.endsWith("/skip-error-table-recovered")) {
				String taskId = sub.substring(0, sub.length() - "/skip-error-table-recovered".length());
				JsonNode bodyNode = parseStrictJson(body, "task/" + taskId + "/skip-error-table-recovered");
				List<String> tables = new ArrayList<>();
				if (bodyNode != null && bodyNode.has("sourceTables") && bodyNode.get("sourceTables").isArray()) {
					for (JsonNode n : bodyNode.get("sourceTables")) {
						tables.add(n.asText());
					}
				}
				boolean modified = false;
				synchronized (storeLock) {
					recoveredTableRequests.computeIfAbsent(taskId, k -> new ArrayList<>()).add(new ArrayList<>(tables));
					Map<String, Map<String, Object>> byTable = skipErrorTables.get(taskId);
					if (byTable != null) {
						for (String t : tables) {
							if (byTable.remove(t) != null) {
								modified = true;
							}
						}
					}
				}
				return ok(modified);
			}
		}
		// Task 专项子端点（errorEvents / saveMergeTableCacheInfo / mergeTablePropertiesRebuildStatus）
		if ("Task".equals(collection) && sub != null) {
			if (sub.startsWith("errorEvents/")) {
				String taskId = sub.substring("errorEvents/".length());
				if (!taskId.isEmpty() && !taskId.contains("/")) {
					JsonNode bodyNode = parseStrictJson(body, "Task/errorEvents/" + taskId);
					if (bodyNode == null || !bodyNode.isArray()) {
						throw new BadRequestException("POST Task/errorEvents/" + taskId + " requires a JSON array of ErrorEvent objects");
					}
					List<Map<String, Object>> errList = new ArrayList<>(bodyNode.size());
					for (int i = 0; i < bodyNode.size(); i++) {
						JsonNode item = bodyNode.get(i);
						if (item == null || !item.isObject()) {
							throw new BadRequestException("POST Task/errorEvents/" + taskId + " item[" + i + "] must be a JSON object");
						}
						errList.add(objectMapper.convertValue(item, new com.fasterxml.jackson.core.type.TypeReference<Map<String, Object>>() {
						}));
					}
					updateField("Task", taskId, "errorEvents", errList);
					return ok(errList);
				}
			}
			if (sub.startsWith("saveMergeTableCacheInfo/")) {
				String taskId = sub.substring("saveMergeTableCacheInfo/".length());
				if (!taskId.isEmpty() && !taskId.contains("/")) {
					JsonNode update = parseJson(body);
					return handleUpdateById(collection, taskId, update);
				}
			}
			if ("mergeTablePropertiesRebuildStatus".equals(sub)) {
				JsonNode bodyNode = parseJson(body);
				JsonNode where = parseWhere(query);
				if (where != null && where.size() > 0) {
					return handleUpdate(collection, where, bodyNode, false);
				}
				return ok(Collections.emptyMap());
			}
		}
		// Task 状态回调端点（按 agentId / taskRecordId / 状态机精确 Fencing，彻底移除 3000ms 时间窗口猜测）
		if ("Task".equals(collection) && sub != null && sub.contains("/")) {
			String action = sub.substring(0, sub.indexOf('/'));
			String taskId = sub.substring(sub.indexOf('/') + 1);
			String statusValue = TASK_STATUS_ACTIONS.get(action);
			if (statusValue != null && !taskId.contains("/")) {
				String callerAgentId = query.get("agentId");
				String callerRecordId = query.get("taskRecordId");
				boolean accepted = false;
				synchronized (storeLock) {
					List<Map<String, Object>> list = collections.computeIfAbsent(collection, k -> new ArrayList<>());
					for (Map<String, Object> doc : list) {
						if (taskId.equals(String.valueOf(doc.get("_id")))) {
							if (isFencedStatusCallback(doc, statusValue, callerAgentId, callerRecordId)) {
								System.out.println("[MockTM] reject fenced " + action + " callback for task " + taskId
										+ " (callerAgent=" + callerAgentId + ", ownerAgent=" + doc.get("agentId")
										+ ", currentStatus=" + doc.get("status") + ")");
								return ok(Collections.singletonMap("successIds", Collections.emptyList()));
							}
							doc.put("status", statusValue);
							accepted = true;
							break;
						}
					}
				}
				List<String> successIds = accepted ? Collections.singletonList(taskId) : Collections.emptyList();
				return ok(Collections.singletonMap("successIds", successIds));
			}
		}
		// {collection}/deleteAll：body {where: json}
		if ("deleteAll".equals(sub)) {
			JsonNode bodyNode = parseJson(body);
			JsonNode where = bodyNode != null && bodyNode.has("where") ? parseJsonString(bodyNode.get("where").asText()) : null;
			synchronized (storeLock) {
				List<Map<String, Object>> list = collections.computeIfAbsent(collection, k -> new ArrayList<>());
				list.removeIf(doc -> matches(where, doc));
			}
			return ok(Collections.emptyList());
		}
		// {collection}/batch：严格要求 JSON 对象数组（非法 JSON 或非对象元素返回 HTTP 400）
		if ("batch".equals(sub)) {
			JsonNode bodyNode = parseStrictJson(body, collection + "/batch");
			if (bodyNode == null || !bodyNode.isArray()) {
				throw new BadRequestException("POST " + collection + "/batch requires JSON array payload");
			}
			List<Map<String, Object>> parsedDocs = new ArrayList<>(bodyNode.size());
			for (int i = 0; i < bodyNode.size(); i++) {
				JsonNode item = bodyNode.get(i);
				if (item == null || !item.isObject()) {
					throw new BadRequestException("POST " + collection + "/batch item[" + i + "] must be a JSON object");
				}
				parsedDocs.add(objectMapper.convertValue(item, new com.fasterxml.jackson.core.type.TypeReference<Map<String, Object>>() {
				}));
			}
			for (Map<String, Object> doc : parsedDocs) {
				insert(collection, doc);
			}
			return ok(Collections.emptyList());
		}
		// {collection}/batchJson：对齐 MonitoringLogsController#batchJson(@RequestBody List<String>)，要求每个字符串均为合法 JSON 对象
		if ("batchJson".equals(sub)) {
			JsonNode bodyNode = parseStrictJson(body, collection + "/batchJson");
			if (bodyNode == null || !bodyNode.isArray()) {
				throw new BadRequestException("POST " + collection + "/batchJson requires JSON array of JSON-object strings");
			}
			List<Map<String, Object>> parsedDocs = new ArrayList<>(bodyNode.size());
			for (int i = 0; i < bodyNode.size(); i++) {
				JsonNode item = bodyNode.get(i);
				if (item == null || !item.isTextual()) {
					throw new BadRequestException("POST " + collection + "/batchJson item[" + i + "] must be a JSON string");
				}
				JsonNode objNode;
				try {
					objNode = objectMapper.readTree(item.asText());
				} catch (JsonProcessingException e) {
					throw new BadRequestException("POST " + collection + "/batchJson item[" + i + "] contains invalid JSON: " + e.getOriginalMessage());
				}
				if (objNode == null || !objNode.isObject()) {
					throw new BadRequestException("POST " + collection + "/batchJson item[" + i + "] must deserialize to a JSON object");
				}
				parsedDocs.add(objectMapper.convertValue(objNode, new com.fasterxml.jackson.core.type.TypeReference<Map<String, Object>>() {
				}));
			}
			for (Map<String, Object> doc : parsedDocs) {
				insert(collection, doc);
			}
			return ok(Collections.emptyList());
		}
		// alarm/task-alerts：引擎 HttpTaskAlertPublisher 上报的数据完整性告警（TAP-12467），严格要求非空 JSON 对象
		if ("alarm".equals(collection) && "task-alerts".equals(sub)) {
			JsonNode bodyNode = parseStrictJson(body, "alarm/task-alerts");
			if (bodyNode == null || !bodyNode.isObject()) {
				throw new BadRequestException("POST alarm/task-alerts requires a JSON object payload");
			}
			Map<String, Object> doc = objectMapper.convertValue(bodyNode, new com.fasterxml.jackson.core.type.TypeReference<Map<String, Object>>() {
			});
			insert("TaskAlerts", doc);
			return ok(doc);
		}
		// alarm/addDatasourceMsg：引擎 HazelcastSourcePdkBaseNode 上报的 DDL 告警事件（TASK_DDL_WARNING），严格要求 JSON 对象
		if ("alarm".equals(collection) && "addDatasourceMsg".equals(sub)) {
			JsonNode bodyNode = parseStrictJson(body, "alarm/addDatasourceMsg");
			if (bodyNode == null || !bodyNode.isObject()) {
				throw new BadRequestException("POST alarm/addDatasourceMsg requires a JSON object payload");
			}
			Map<String, Object> doc = objectMapper.convertValue(bodyNode, new com.fasterxml.jackson.core.type.TypeReference<Map<String, Object>>() {
			});
			insert("AlarmDatasourceMsg", doc);
			return ok(doc);
		}
		// {collection}/customCount：返回 {count}
		if ("customCount".equals(sub)) {
			JsonNode bodyNode = parseJson(body);
			Map<String, Object> whereMap = new HashMap<>();
			if (bodyNode != null && bodyNode.isObject()) {
				bodyNode.fields().forEachRemaining(e -> whereMap.put(e.getKey(), convertJsonNode(e.getValue())));
			}
			long count = find(collection).stream().filter(doc -> matches(whereMap, doc)).count();
			return ok(Collections.singletonMap("count", count));
		}
		// {collection}/logSetting/{level}/{taskId}：按 id 更新
		if (sub != null && sub.startsWith("logSetting/")) {
			String taskId = sub.substring("logSetting/".length()).split("/")[1];
			JsonNode update = parseJson(body);
			return handleUpdateById(collection, taskId, update);
		}
		// {collection}/{id}：按 id 更新（updateById / findAndModify 更新）
		if (sub != null && !sub.isEmpty() && !sub.contains("/")) {
			JsonNode update = parseJson(body);
			return handleUpdateById(collection, sub, update);
		}

		// 通用插入/upsert：有 where 参数则按 where 更新，否则插入
		JsonNode bodyNode = parseJson(body);
		JsonNode where = parseWhere(query);
		if (where != null && where.size() > 0) {
			return handleUpdate(collection, where, bodyNode, true);
		}
		if (bodyNode != null && bodyNode.isArray()) {
			for (JsonNode item : bodyNode) {
				if (!item.isObject()) {
					continue; // 容忍标量数组（如表名列表），不做 Map 反序列化
				}
				insert(collection, objectMapper.convertValue(item, new com.fasterxml.jackson.core.type.TypeReference<Map<String, Object>>() {
				}));
			}
		} else if (bodyNode != null && bodyNode.isObject()) {
			Map<String, Object> doc = objectMapper.convertValue(bodyNode, new com.fasterxml.jackson.core.type.TypeReference<Map<String, Object>>() {
			});
			insert(collection, doc);
			return ok(doc);
		}
		return ok(Collections.emptyList());
	}

	private Integer consumeInjectedFault(String resource) {
		for (Map.Entry<String, HttpFaultRule> entry : injectedHttpFaults.entrySet()) {
			if (resource.startsWith(entry.getKey())) {
				int left = entry.getValue().remainingHits().getAndUpdate(v -> v > 0 ? v - 1 : 0);
				if (left > 0) {
					return entry.getValue().statusCode();
				}
			}
		}
		return null;
	}

	private byte[] tryCustomEndpoints(String method, String resource, Map<String, String> query, byte[] body) throws IOException {
		for (CustomEndpointRule rule : customEndpoints) {
			if ((rule.method() == null || rule.method().equalsIgnoreCase(method))
					&& resource.startsWith(rule.resourcePrefix())) {
				byte[] out = rule.handler().handle(method, resource, query, body);
				if (out != null) {
					return out;
				}
			}
		}
		return null;
	}

	private byte[] handleLogin(byte[] body) throws IOException {
		JsonNode bodyNode = parseJson(body);
		String requestedCode = bodyNode != null ? bodyNode.path("accesscode").asText(null) : null;
		if (requestedCode != null && !requestedCode.isEmpty() && !accessCode.equals(requestedCode)) {
			return error(401, "Invalid accesscode");
		}
		String userId = "it-user-id";
		Map<String, Object> loginResp = new LinkedHashMap<>();
		loginResp.put("id", UUID.randomUUID().toString().replace("-", ""));
		loginResp.put("created", ISO_MILLIS_UTC.format(Instant.now()));
		loginResp.put("userId", userId);
		loginResp.put("ttl", 24L * 60 * 60);
		return ok(loginResp);
	}

	/** pdk/jar/v2：引擎 PdkUtil.downloadPdkFileIfNeed 按任务配置（DatabaseType 的
	 *  jarFile/jarRid/pdkHash）下载 connector jar，返回 jar 二进制流 */
	private byte[] handlePdkJarDownload(Map<String, String> query) throws IOException {
		byte[] synthetic = resolveSyntheticJar(query);
		if (synthetic != null) {
			return synthetic;
		}
		File jar = resolveConnectorJar(query);
		if (jar == null) {
			return error(404, "No connector jar found for pdkHash=" + query.get("pdkHash")
					+ ", fileName=" + query.get("fileName") + " in " + connectorJarDir);
		}
		return Files.readAllBytes(jar.toPath());
	}

	private byte[] resolveSyntheticJar(Map<String, String> query) {
		if (syntheticJars.isEmpty()) {
			return null;
		}
		String fileName = query.get("fileName");
		if (fileName != null && syntheticJars.containsKey(fileName)) {
			return syntheticJars.get(fileName);
		}
		String pdkHash = query.get("pdkHash");
		if (pdkHash != null) {
			String prefix = pdkHash.endsWith("-pdk-hash")
					? pdkHash.substring(0, pdkHash.length() - "-pdk-hash".length())
					: (pdkHash.contains("-") ? pdkHash.substring(0, pdkHash.indexOf('-')) : pdkHash);
			for (Map.Entry<String, byte[]> entry : syntheticJars.entrySet()) {
				if (entry.getKey().startsWith(prefix + "-connector")) {
					return entry.getValue();
				}
			}
		}
		return null;
	}

	private String bytesMd5(byte[] bytes) {
		try {
			MessageDigest digest = MessageDigest.getInstance("MD5");
			return new BigInteger(1, digest.digest(bytes)).toString(16);
		} catch (Exception e) {
			return null;
		}
	}

	public File getConnectorJarDir() {
		return connectorJarDir;
	}

	/** 按下载参数定位要提供的 connector jar：按文件体积降序优先选 Shaded Fat JAR（避免命中未 shade 薄包），
	 *  优先 fileName 精确匹配，回退 pdkHash 数据库类型前缀（首个 - 之前）匹配 */
	private File resolveConnectorJar(Map<String, String> query) {
		if (connectorJarDir == null || !connectorJarDir.isDirectory()) {
			return null;
		}
		// 递归扫描：兼容扁平 jar 目录与 maven 仓库布局 {artifactId}/{version}/{jar}
		List<File> jars = new ArrayList<>();
		try (java.util.stream.Stream<Path> stream = Files.walk(connectorJarDir.toPath())) {
			stream.filter(Files::isRegularFile)
					.map(Path::toFile)
					.filter(f -> {
						String name = f.getName().toLowerCase(Locale.ROOT);
						return name.endsWith(".jar")
								&& !name.endsWith("-sources.jar")
								&& !name.endsWith("-javadoc.jar")
								&& !name.endsWith("-tests.jar")
								&& !name.startsWith("original-");
					})
					.forEach(jars::add);
		} catch (IOException e) {
			return null;
		}
		if (jars.isEmpty()) {
			return null;
		}
		jars.sort((a, b) -> Long.compare(b.length(), a.length()));
		String fileName = query.get("fileName");
		if (fileName != null && !fileName.isEmpty()) {
			for (File f : jars) {
				if (f.getName().equals(fileName)) {
					return f;
				}
			}
		}
		String pdkHash = query.get("pdkHash");
		if (pdkHash != null) {
			// pdkHash（如 mysql-pdk-hash）与 jar 文件名（mysql-connector-1.0-SNAPSHOT.jar）
			// 无直接包含关系，取数据库类型前缀 + -connector 约定匹配：
			// 不能只匹配前缀（mongodb- 会先命中 mongodb-storage-module 等非连接器构件）
			String prefix = pdkHash.contains("-") ? pdkHash.substring(0, pdkHash.indexOf('-')) : pdkHash;
			if ("sqlserver".equalsIgnoreCase(prefix)) {
				prefix = "mssql";
			} else if ("postgresql".equalsIgnoreCase(prefix)) {
				prefix = "postgres";
			}
			for (File f : jars) {
				if (f.getName().startsWith(prefix + "-connector")) {
					return f;
				}
			}
		}
		return null;
	}

	/** 文件 MD5（格式与 TM 侧 PdkSourceUtils.getFileMD5 一致：BigInteger(1, digest).toString(16) 小写 hex） */
	private String fileMd5(File file) {
		try (InputStream in = new FileInputStream(file)) {
			MessageDigest digest = MessageDigest.getInstance("MD5");
			byte[] buffer = new byte[8192];
			int len;
			while ((len = in.read(buffer)) != -1) {
				digest.update(buffer, 0, len);
			}
			return new BigInteger(1, digest.digest()).toString(16);
		} catch (Exception e) {
			return null;
		}
	}

	// ==================== DELETE ====================

	private byte[] handleDelete(String resource, Map<String, String> query) throws IOException {
		String[] parts = resource.split("/", 2);
		String collection = parts[0];
		String sub = parts.length > 1 ? parts[1] : null;

		// task/{taskId}/skip-error-table-status：SkipErrorTableStorage#getAllTableStatus
		if (("task".equals(collection) || "Task".equals(collection))
				&& sub != null && sub.endsWith("/skip-error-table-status")) {
			String taskId = sub.substring(0, sub.length() - "/skip-error-table-status".length());
			List<Map<String, Object>> statuses = new ArrayList<>();
			synchronized (storeLock) {
				Map<String, Map<String, Object>> byTable = skipErrorTables.get(taskId);
				if (byTable != null) {
					for (Map<String, Object> rec : byTable.values()) {
						Map<String, Object> vo = new LinkedHashMap<>();
						vo.put("sourceTable", rec.get("sourceTable"));
						vo.put("status", rec.get("status"));
						statuses.add(vo);
					}
				}
			}
			return ok(statuses);
		}
		synchronized (storeLock) {
			List<Map<String, Object>> list = collections.computeIfAbsent(collection, k -> new ArrayList<>());
			// {collection}/deleteAll：按 where 参数删除（HttpTMIMap.delete 的 DELETE HazelcastPersistence/deleteAll）
			if ("deleteAll".equals(sub)) {
				JsonNode where = parseWhere(query);
				list.removeIf(doc -> matches(where, doc));
				return ok(Collections.emptyList());
			}
			if (sub != null && !sub.isEmpty() && !sub.contains("/")) {
				list.removeIf(doc -> sub.equals(String.valueOf(doc.get("_id"))));
			} else {
				JsonNode where = parseWhere(query);
				list.removeIf(doc -> matches(where, doc));
			}
		}
		return ok(Collections.emptyList());
	}

	// ==================== 更新语义 ====================

	private byte[] handlePartialSchemaUpdate(JsonNode where, JsonNode update) {
		int matched = 0;
		synchronized (storeLock) {
			List<Map<String, Object>> list = collections.computeIfAbsent("Connections", k -> new ArrayList<>());
			for (Map<String, Object> doc : list) {
				if (matches(where, doc)) {
					applyUpdate(doc, update, false);
					String connId = String.valueOf(doc.get("_id"));
					partialSchemaUpdateCounts.merge(connId, 1, Integer::sum);
					matched++;
				}
			}
		}
		Map<String, Object> resp = new LinkedHashMap<>();
		resp.put("count", matched);
		resp.put("matchedCount", matched);
		resp.put("modifiedCount", matched);
		return ok(resp);
	}

	private byte[] handleUpdate(String collection, JsonNode where, JsonNode update, boolean upsert) {
		if ("alarm".equals(collection) && where != null && update != null && update.isObject()) {
			String alarmTaskId = where.has("taskId") && !where.get("taskId").isNull() ? where.get("taskId").asText() : null;
			JsonNode setNode = update.has("$set") && update.get("$set").isObject() ? update.get("$set") : update;
			if (alarmTaskId != null && setNode.has("retryTimes") && setNode.get("retryTimes").isNumber()) {
				retryAlarmUpdates.computeIfAbsent(alarmTaskId, k -> Collections.synchronizedList(new ArrayList<>()))
						.add(setNode.get("retryTimes").asLong());
			}
		}
		int matched = 0;
		synchronized (storeLock) {
			List<Map<String, Object>> list = collections.computeIfAbsent(collection, k -> new ArrayList<>());
			for (Map<String, Object> doc : list) {
				if (matches(where, doc)) {
					applyUpdate(doc, update, false);
					recordUpdateObservations(collection, doc, update);
					matched++;
				}
			}
			if (matched == 0 && upsert) {
				Map<String, Object> newDoc = new HashMap<>();
				if (where != null) {
					where.fields().forEachRemaining(e -> setByPath(newDoc, e.getKey(), convertJsonNode(e.getValue())));
				}
				applyUpdate(newDoc, update, true);
				if (!newDoc.containsKey("_id")) {
					newDoc.put("_id", UUID.randomUUID().toString().replace("-", ""));
				}
				list.add(newDoc);
				recordUpdateObservations(collection, newDoc, update);
				matched = 1;
			}
		}
		return ok(Collections.singletonMap("count", matched));
	}

	@SuppressWarnings("unchecked")
	private void recordUpdateObservations(String collection, Map<String, Object> doc, JsonNode update) {
		if (update == null || !update.isObject()) {
			return;
		}
		JsonNode setNode = update.has("$set") && update.get("$set").isObject() ? update.get("$set") : update;
		if ("Task".equals(collection) && setNode.has("attrs.milestone")) {
			String taskId = String.valueOf(doc.get("_id"));
			Object attrsObj = doc.get("attrs");
			if (attrsObj instanceof Map) {
				Object msObj = ((Map<?, ?>) attrsObj).get("milestone");
				if (msObj instanceof Map) {
					List<Map<String, Object>> history = milestoneSnapshots.computeIfAbsent(
							taskId, k -> Collections.synchronizedList(new ArrayList<>()));
					history.add(deepCopy((Map<String, Object>) msObj));
				}
			}
		}
		if ("Connections".equals(collection) && setNode.has("schema.tables")) {
			String connId = String.valueOf(doc.get("_id"));
			JsonNode tablesNode = setNode.get("schema.tables");
			if (tablesNode != null && tablesNode.isArray()) {
				List<String> names = reportedSchemaTables.computeIfAbsent(
						connId, k -> Collections.synchronizedList(new ArrayList<>()));
				for (JsonNode t : tablesNode) {
					String name = t.path("name").asText(null);
					if (name == null || name.isEmpty()) {
						name = t.path("id").asText(null);
					}
					if (name == null || name.isEmpty()) {
						name = t.path("original_name").asText(null);
					}
					if (name != null && !name.isEmpty()) {
						names.add(name);
					}
				}
			}
		}
	}

	private byte[] handleUpdateById(String collection, String id, JsonNode update) {
		synchronized (storeLock) {
			List<Map<String, Object>> list = collections.computeIfAbsent(collection, k -> new ArrayList<>());
			for (Map<String, Object> doc : list) {
				if (id.equals(String.valueOf(doc.get("_id")))) {
					applyUpdate(doc, update, false);
					return ok(deepCopy(doc));
				}
			}
		}
		return ok(null);
	}

	/** 严格 Fencing 校验：按 agentId、taskRecordId 与合法状态机转移拦截旧轮次迟到回调，绝不依赖时间窗猜测。 */
	private boolean isFencedStatusCallback(
			Map<String, Object> doc, String targetStatus, String callerAgentId, String callerRecordId) {
		String ownerAgent = doc.get("agentId") != null ? String.valueOf(doc.get("agentId")) : null;
		if (callerAgentId != null && !callerAgentId.isBlank()
				&& ownerAgent != null && !ownerAgent.isBlank()
				&& !callerAgentId.equals(ownerAgent)) {
			return true;
		}
		String ownerRecord = doc.get("taskRecordId") != null ? String.valueOf(doc.get("taskRecordId")) : null;
		if (callerRecordId != null && !callerRecordId.isBlank()
				&& ownerRecord != null && !ownerRecord.isBlank()
				&& !callerRecordId.equals(ownerRecord)) {
			return true;
		}
		// 尚未被认领启动的 wait_run 任务，拒绝被上一轮尾部 stop/stopped 回调覆写为停机态
		return ("stop".equals(targetStatus) || "stopped".equals(targetStatus)) && "wait_run".equals(String.valueOf(doc.get("status")));
	}

	/** Task 状态回调动作 → 任务状态值（与 TM TaskService / TaskDto 常量语义一致） */
	private static final Map<String, String> TASK_STATUS_ACTIONS = new HashMap<>();

	static {
		TASK_STATUS_ACTIONS.put("running", "running");
		TASK_STATUS_ACTIONS.put("runError", "error");
		TASK_STATUS_ACTIONS.put("stopped", "stop");
		TASK_STATUS_ACTIONS.put("complete", "complete");
		TASK_STATUS_ACTIONS.put("renew", "renewing");
		TASK_STATUS_ACTIONS.put("systemStop", "stopping");
		TASK_STATUS_ACTIONS.put("stop", "stopping");
	}


	/** 应用 mongo update 操作符：$set/$setOnInsert/$inc/$unset/$push（点路径展开） */
	private void applyUpdate(Map<String, Object> doc, JsonNode update, boolean isInsert) {
		if (update == null || !update.isObject()) {
			return;
		}
		update.fields().forEachRemaining(entry -> {
			String op = entry.getKey();
			JsonNode value = entry.getValue();
			if ("$set".equals(op)) {
				value.fields().forEachRemaining(e -> setByPath(doc, e.getKey(), convertJsonNode(e.getValue())));
			} else if ("$setOnInsert".equals(op)) {
				if (isInsert) {
					value.fields().forEachRemaining(e -> setByPath(doc, e.getKey(), convertJsonNode(e.getValue())));
				}
			} else if ("$inc".equals(op)) {
				value.fields().forEachRemaining(e -> {
					Object old = getByPath(doc, e.getKey());
					long delta = e.getValue().asLong();
					long base = old instanceof Number ? ((Number) old).longValue() : 0;
					setByPath(doc, e.getKey(), base + delta);
				});
			} else if ("$unset".equals(op)) {
				value.fields().forEachRemaining(e -> removeByPath(doc, e.getKey()));
			} else if ("$push".equals(op)) {
				value.fields().forEachRemaining(e -> {
					Object old = getByPath(doc, e.getKey());
					List<Object> listValue;
					if (old instanceof List) {
						listValue = (List<Object>) old;
					} else {
						listValue = new ArrayList<>();
						setByPath(doc, e.getKey(), listValue);
					}
					listValue.add(convertJsonNode(e.getValue()));
				});
			} else {
				// 非操作符（如普通字段覆盖）直接赋值
				setByPath(doc, op, convertJsonNode(value));
			}
		});
	}

	// ==================== where/filter 匹配 ====================

	private JsonNode parseWhere(Map<String, String> query) throws IOException {
		String whereStr = query.get("where");
		if (whereStr == null || whereStr.isEmpty()) {
			return null;
		}
		JsonNode where = parseLenient(whereStr);
		// HttpTMIMap.whereQuery 构造的 where 参数为 {where: "{...inner json...}", access_token: xxx}
		// （外层是 Java Map toString，内层是合法 JSON 字符串），取 where 子节点作为真正查询条件
		if (where != null && where.has("where")) {
			JsonNode inner = where.get("where");
			if (inner.isTextual()) {
				return parseLenient(inner.asText());
			}
			if (inner.isObject()) {
				return inner;
			}
		}
		return where;
	}

	/** 普通集合 GET 查询统一用 filter 参数（引擎 MongoTemplate 的 find 走 GET {collection}?filter={where:...}），
	 *  兼容直接 where 参数 */
	private JsonNode parseCollectionWhere(Map<String, String> query) throws IOException {
		if (query.containsKey("filter") && !query.get("filter").isEmpty()) {
			return parseFilterWhere(query);
		}
		return parseWhere(query);
	}

	private JsonNode parseFilter(String filterStr) throws IOException {
		if (filterStr == null || filterStr.isEmpty()) {
			return null;
		}
		return parseLenient(filterStr);
	}

	/** 解析 HttpTMIMap.filterQuery 的嵌套 filter 参数：{"where":"{...inner json...}"} → 真正的 where JsonNode */
	private JsonNode parseFilterWhere(Map<String, String> query) throws IOException {
		String filterStr = query.get("filter");
		if (filterStr == null || filterStr.isEmpty()) {
			return null;
		}
		JsonNode filter = parseLenient(filterStr);
		if (filter != null && filter.has("where")) {
			JsonNode whereNode = filter.get("where");
			if (whereNode.isTextual()) {
				return parseLenient(whereNode.asText());
			}
			return whereNode;
		}
		return filter;
	}

	/**
	 * 容错 JSON 解析：标准 JSON 失败时兼容 Java Map.toString 格式
	 * （如 HttpTMIMap 把 {filter: {where: json}} 直接 toString 后作为 query 参数发送，
	 * 真实 TM 依赖 Spring MVC 对嵌套 Map 的容错解析，MockTM 需对齐）。
	 */
	private JsonNode parseLenient(String json) throws IOException {
		if (json == null || json.isEmpty()) {
			return null;
		}
		try {
			return objectMapper.readTree(json);
		} catch (JsonProcessingException e) {
			// Java Map.toString 格式：{k=v, k2=v2}，value 可能是嵌套 JSON 字符串/对象
			if (json.startsWith("{") && json.endsWith("}")) {
				String inner = json.substring(1, json.length() - 1);
				ObjectNode node = objectMapper.createObjectNode();
				for (String part : splitTopLevel(inner, ',')) {
					int eq = part.indexOf('=');
					if (eq > 0) {
						String key = part.substring(0, eq).trim();
						String value = part.substring(eq + 1).trim();
						node.set(key, parseLenientValue(value));
					}
				}
				if (!node.isEmpty()) {
					return node;
				}
			}
			throw new IOException("Invalid JSON: " + json, e);
		}
	}

	/** 解析 lenient value：嵌套 JSON 字符串/对象/数组/数字/布尔/普通文本 */
	private JsonNode parseLenientValue(String value) {
		if (value == null || value.isEmpty()) {
			return objectMapper.nullNode();
		}
		try {
			return objectMapper.readTree(value);
		} catch (JsonProcessingException e) {
			// 普通文本：去掉可能的引号
			String v = value;
			if (v.length() >= 2 && ((v.startsWith("\"") && v.endsWith("\"")) || (v.startsWith("'") && v.endsWith("'")))) {
				v = v.substring(1, v.length() - 1);
			}
			return objectMapper.getNodeFactory().textNode(v);
		}
	}

	/** 按顶层分隔符拆分（跟踪 {} [] "" 深度，忽略嵌套内容中的分隔符） */
	private static List<String> splitTopLevel(String s, char sep) {
		List<String> parts = new ArrayList<>();
		int depth = 0;
		boolean inString = false;
		char quote = 0;
		int start = 0;
		for (int i = 0; i < s.length(); i++) {
			char c = s.charAt(i);
			if (inString) {
				if (c == '\\') {
					i++;
				} else if (c == quote) {
					inString = false;
				}
			} else if (c == '"' || c == '\'') {
				inString = true;
				quote = c;
			} else if (c == '{' || c == '[') {
				depth++;
			} else if (c == '}' || c == ']') {
				depth--;
			} else if (c == sep && depth == 0) {
				parts.add(s.substring(start, i).trim());
				start = i + 1;
			}
		}
		if (start < s.length()) {
			parts.add(s.substring(start).trim());
		}
		return parts;
	}

	private boolean matches(JsonNode where, Map<String, Object> doc) {
		if (where == null || where.size() == 0) {
			return true;
		}
		// 顶层 $or/$and 可与普通字段混合（如 TapdataTaskScheduler.findStopTask 的
		// {"_id":xxx,"$or":[{status:stopping},{status:stop}]}）：先逐字段匹配普通条件，
		// 再按 $or（任一子条件命中）/ $and（全部命中）合并逻辑条件结果
		JsonNode orNode = where.get("$or");
		JsonNode andNode = where.get("$and");
		if (orNode != null || andNode != null) {
			Iterator<Map.Entry<String, JsonNode>> it = where.fields();
			while (it.hasNext()) {
				Map.Entry<String, JsonNode> entry = it.next();
				if ("$or".equals(entry.getKey()) || "$and".equals(entry.getKey())) {
					continue;
				}
				if (!matchField(entry.getKey(), entry.getValue(), doc)) {
					return false;
				}
			}
			if (orNode != null && orNode.isArray()) {
				for (JsonNode cond : orNode) {
					if (matches(cond, doc)) {
						return true;
					}
				}
				return false;
			}
			if (andNode != null && andNode.isArray()) {
				for (JsonNode cond : andNode) {
					if (!matches(cond, doc)) {
						return false;
					}
				}
				return true;
			}
		}
		Iterator<Map.Entry<String, JsonNode>> it = where.fields();
		while (it.hasNext()) {
			Map.Entry<String, JsonNode> entry = it.next();
			if (!matchField(entry.getKey(), entry.getValue(), doc)) {
				return false;
			}
		}
		return true;
	}

	private boolean matches(Map<String, Object> where, Map<String, Object> doc) {
		if (where == null || where.isEmpty()) {
			return true;
		}
		for (Map.Entry<String, Object> entry : where.entrySet()) {
			if (!matchField(entry.getKey(), entry.getValue(), doc)) {
				return false;
			}
		}
		return true;
	}

	private boolean matchField(String key, Object condition, Map<String, Object> doc) {
		Object actual = getByPath(doc, key);
		return compareCondition(actual, condition) == 0;
	}

	private boolean matchField(String key, JsonNode condition, Map<String, Object> doc) {
		Object actual = getByPath(doc, key);
		if (condition.isObject() && !condition.isEmpty()) {
			// 运算符条件 {"$ne":..., "$in":..., "$gte":...}
			boolean allMatch = true;
			boolean hasOperator = false;
			Iterator<Map.Entry<String, JsonNode>> it = condition.fields();
			while (it.hasNext()) {
				Map.Entry<String, JsonNode> entry = it.next();
				if (entry.getKey().startsWith("$") || entry.getKey().startsWith("inq")) {
					hasOperator = true;
					if (!matchOperator(entry.getKey(), entry.getValue(), actual)) {
						allMatch = false;
						break;
					}
				}
			}
			if (hasOperator) {
				return allMatch;
			}
			return compareCondition(actual, convertJsonNode(condition)) == 0;
		}
		return compareCondition(actual, convertJsonNode(condition)) == 0;
	}

	private boolean matchOperator(String op, JsonNode expected, Object actual) {
		switch (op) {
			case "$ne":
				return !valuesEqual(actual, convertJsonNode(expected));
			case "$in":
			case "inq":
				if (expected.isArray()) {
					for (JsonNode item : expected) {
						if (valuesEqual(actual, convertJsonNode(item))) {
							return true;
						}
					}
					return false;
				}
				return false;
			case "$nin":
				if (expected.isArray()) {
					for (JsonNode item : expected) {
						if (valuesEqual(actual, convertJsonNode(item))) {
							return false;
						}
					}
					return true;
				}
				return false;
			case "$gt":
				return compareCondition(actual, convertJsonNode(expected)) > 0;
			case "$gte":
				return compareCondition(actual, convertJsonNode(expected)) >= 0;
			case "$lt":
				return compareCondition(actual, convertJsonNode(expected)) < 0;
			case "$lte":
				return compareCondition(actual, convertJsonNode(expected)) <= 0;
			case "$exists": {
				boolean exists = actual != null;
				return expected.asBoolean() ? exists : !exists;
			}
			case "$regex":
				try {
					return actual != null && String.valueOf(actual).matches(expected.asText());
				} catch (Exception e) {
					return false;
				}
			default:
				return compareCondition(actual, convertJsonNode(expected)) == 0;
		}
	}

	@SuppressWarnings({"unchecked", "rawtypes"})
	private int compareCondition(Object actual, Object expected) {
		if (actual == null && expected == null) {
			return 0;
		}
		if (actual == null) {
			return -1;
		}
		if (expected == null) {
			return 1;
		}
		if (actual instanceof Number && expected instanceof Number) {
			return Double.compare(((Number) actual).doubleValue(), ((Number) expected).doubleValue());
		}
		if (actual instanceof Comparable && actual.getClass().isInstance(expected)) {
			return ((Comparable) actual).compareTo(expected);
		}
		if (expected instanceof Number && actual instanceof String) {
			try {
				return Double.compare(Double.parseDouble((String) actual), ((Number) expected).doubleValue());
			} catch (NumberFormatException ignore) {
			}
		}
		return String.valueOf(actual).compareTo(String.valueOf(expected));
	}

	private boolean valuesEqual(Object actual, Object expected) {
		return compareCondition(actual, expected) == 0;
	}

	private boolean compareCondition(JsonNode expected, Object actual) {
		return compareCondition(actual, convertJsonNode(expected)) == 0;
	}

	// ==================== 工具 ====================

	/** 按点路径取值（stats.total.source_received） */
	@SuppressWarnings("unchecked")
	private Object getByPath(Map<String, Object> doc, String path) {
		if (!path.contains(".")) {
			return doc.get(path);
		}
		String[] keys = path.split("\\.");
		Object current = doc;
		for (String key : keys) {
			if (current instanceof Map) {
				current = ((Map<String, Object>) current).get(key);
			} else {
				return null;
			}
		}
		return current;
	}

	@SuppressWarnings("unchecked")
	private void setByPath(Map<String, Object> doc, String path, Object value) {
		if (!path.contains(".")) {
			doc.put(path, value);
			return;
		}
		String[] keys = path.split("\\.");
		Map<String, Object> current = doc;
		for (int i = 0; i < keys.length - 1; i++) {
			Object next = current.get(keys[i]);
			if (!(next instanceof Map)) {
				Map<String, Object> child = new HashMap<>();
				current.put(keys[i], child);
				current = child;
			} else {
				current = (Map<String, Object>) next;
			}
		}
		current.put(keys[keys.length - 1], value);
	}

	@SuppressWarnings("unchecked")
	private void removeByPath(Map<String, Object> doc, String path) {
		if (!path.contains(".")) {
			doc.remove(path);
			return;
		}
		String[] keys = path.split("\\.");
		Map<String, Object> current = doc;
		for (int i = 0; i < keys.length - 1; i++) {
			Object next = current.get(keys[i]);
			if (!(next instanceof Map)) {
				return;
			}
			current = (Map<String, Object>) next;
		}
		current.remove(keys[keys.length - 1]);
	}

	private Object convertJsonNode(JsonNode node) {
		if (node == null || node.isNull()) {
			return null;
		}
		if (node.isObject()) {
			Map<String, Object> map = new LinkedHashMap<>();
			node.fields().forEachRemaining(e -> map.put(e.getKey(), convertJsonNode(e.getValue())));
			return map;
		}
		if (node.isArray()) {
			List<Object> list = new ArrayList<>();
			node.forEach(item -> list.add(convertJsonNode(item)));
			return list;
		}
		if (node.isTextual()) {
			return node.asText();
		}
		if (node.isBoolean()) {
			return node.asBoolean();
		}
		if (node.isIntegralNumber()) {
			return node.asLong();
		}
		if (node.isFloatingPointNumber()) {
			return node.asDouble();
		}
		return node.asText();
	}

	private Map<String, Object> deepCopy(Map<String, Object> doc) {
		try {
			return objectMapper.convertValue(doc, new com.fasterxml.jackson.core.type.TypeReference<Map<String, Object>>() {
			});
		} catch (IllegalArgumentException e) {
			return new LinkedHashMap<>(doc);
		}
	}

	private Map<String, String> parseQuery(String rawQuery) {
		Map<String, String> map = new HashMap<>();
		if (rawQuery == null || rawQuery.isEmpty()) {
			return map;
		}
		for (String pair : rawQuery.split("&")) {
			int idx = pair.indexOf('=');
			if (idx > 0) {
				map.put(pair.substring(0, idx), java.net.URLDecoder.decode(pair.substring(idx + 1), StandardCharsets.UTF_8));
			} else if (idx < 0) {
				map.put(pair, "");
			}
		}
		return map;
	}

	private JsonNode parseStrictJson(byte[] body, String endpoint) {
		if (body == null || body.length == 0) {
			throw new BadRequestException("Empty JSON body for " + endpoint);
		}
		String json = new String(body, StandardCharsets.UTF_8);
		try {
			return objectMapper.readTree(json);
		} catch (JsonProcessingException e) {
			throw new BadRequestException("Invalid JSON for " + endpoint + ": " + e.getOriginalMessage());
		}
	}

	private JsonNode parseJson(byte[] body) throws IOException {
		if (body == null || body.length == 0) {
			return null;
		}
		return parseJsonString(new String(body, StandardCharsets.UTF_8));
	}

	private JsonNode parseJsonString(String json) throws IOException {
		try {
			return objectMapper.readTree(json);
		} catch (JsonProcessingException e) {
			throw new IOException("Invalid JSON: " + json, e);
		}
	}

	private byte[] readBody(HttpServerExchange exchange) throws IOException {
		ByteArrayOutputStream out = new ByteArrayOutputStream();
		try (InputStream in = exchange.getInputStream()) {
			// 引擎 RestTemplateOperator 对 >1024B 的请求体会 gzip 压缩
			InputStream source = in;
			String encoding = exchange.getRequestHeaders().getFirst(Headers.CONTENT_ENCODING);
			if (encoding != null && encoding.toLowerCase().contains("gzip")) {
				source = new GZIPInputStream(in);
			}
			byte[] buffer = new byte[8192];
			int n;
			while ((n = source.read(buffer)) != -1) {
				out.write(buffer, 0, n);
			}
		}
		return out.toByteArray();
	}

	private byte[] ok(Object data) {
		return buildResponse(SUCCESS_CODE, data, null);
	}

	private byte[] okString(String data) {
		return buildResponse(SUCCESS_CODE, data, null);
	}

	private byte[] error(int code, String message) {
		return buildResponse(String.valueOf(code), null, message);
	}

	private byte[] buildResponse(String code, Object data, String message) {
		Map<String, Object> resp = new LinkedHashMap<>();
		resp.put("code", code);
		if (message != null) {
			resp.put("message", message);
		}
		if (data != null) {
			resp.put("data", data);
		}
		resp.put("reqId", UUID.randomUUID().toString());
		resp.put("ts", System.currentTimeMillis());
		try {
			return objectMapper.writeValueAsBytes(resp);
		} catch (IOException e) {
			throw new UncheckedIOException("MockTM: serialize response failed", e);
		}
	}
}
