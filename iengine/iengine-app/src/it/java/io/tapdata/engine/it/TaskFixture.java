package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.schema.DataSourceDefinitionDto;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.schema.TableIndex;
import com.tapdata.tm.commons.schema.TransformerWsMessageDto;
import com.tapdata.tm.commons.schema.bean.SourceDto;
import com.tapdata.tm.commons.schema.bean.SourceTypeEnum;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.MetaDataBuilderUtils;
import io.tapdata.entity.schema.TapConstraint;
import io.tapdata.entity.schema.partition.TapPartition;
import io.tapdata.testsupport.RealConnectorGate;
import org.apache.commons.lang3.StringUtils;
import org.bson.types.ObjectId;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.jar.Attributes;
import java.util.jar.JarFile;
import java.util.jar.Manifest;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;

/**
 * 任务运行所需 TM 侧数据的预置器，与 {@link TaskDtoBuilder} 配合：
 * <ol>
 *   <li>Connections 集合：源/目标连接——引擎 startTask 时
 *       {@code ConnectionUtil.getConnection(connectionId)} 按 _id 查询</li>
 *   <li>DatabaseTypes 集合：pdkHash → DatabaseType——引擎
 *       {@code ConnectionUtil.getDatabaseType} 按 pdkHash 查询</li>
 *   <li>Task/transformAllParam/{taskId}：模型推演全部参数（TransformerWsMessageDto：
 *       taskDto + options + metadataInstancesDtoList + dataSourceMap + definitionDtoMap），
 *       引擎 {@code engineTransformSchema} 经 DAGDataServiceImpl 从
 *       metadataInstancesDtoList 构建 metadataMap 加载模型（不查 TM 模型库）</li>
 * </ol>
 * <p>
 * 模型字段（metadataInstancesDtoList）必须与真实源库表结构一致——引擎/连接器按此模型
 * 读取与写入数据。冒烟级字段规格由 {@link #field(String, String, TapType, boolean)} 提供。
 */
public class TaskFixture {

	/** 解析 connector jar 内 spec json 的轻量 Jackson mapper（仅用于抽取 dataTypes 表达式） */
	private static final com.fasterxml.jackson.databind.ObjectMapper CONNECTOR_SPEC_MAPPER =
			new com.fasterxml.jackson.databind.ObjectMapper();

	private TaskFixture() {
	}

	// ==================== 连接规格 ====================

	/** 一个连接的描述（Connections 文档 + DatabaseTypes 文档 + dataSourceMap 共用） */
	public static class ConnSpec {
		public String id;
		public String name;
		/** connection_type：source/target/source_target */
		public String connectionType;
		/** database_type：mysql/mongodb 等（Connections.database_type + DatabaseType.type） */
		public String databaseType;
		public String pdkHash;
		public String pdkType;
		/** PDK 连接配置（connector 读取的 config，如 host/port/user/password/database） */
		public Map<String, Object> config;
		public Boolean heartbeatEnable;
		public List<String> capabilityIds;

		public ConnSpec id(String id) {
			this.id = id;
			return this;
		}

		public ConnSpec name(String name) {
			this.name = name;
			return this;
		}

		public ConnSpec connectionType(String connectionType) {
			this.connectionType = connectionType;
			return this;
		}

		public ConnSpec databaseType(String databaseType) {
			this.databaseType = databaseType;
			return this;
		}

		public ConnSpec pdkHash(String pdkHash) {
			this.pdkHash = pdkHash;
			return this;
		}

		public ConnSpec pdkType(String pdkType) {
			this.pdkType = pdkType;
			return this;
		}

		public ConnSpec config(Map<String, Object> config) {
			this.config = config;
			return this;
		}

		public ConnSpec heartbeatEnable(Boolean heartbeatEnable) {
			this.heartbeatEnable = heartbeatEnable;
			return this;
		}

		public ConnSpec capabilityIds(List<String> capabilityIds) {
			this.capabilityIds = capabilityIds == null ? null : new ArrayList<>(capabilityIds);
			return this;
		}

		/** MySQL 连接（config key 与 mysql connector 的 connection 组一致） */
		public static ConnSpec mysql(String id, String host, int port, String user, String password, String database) {
			Map<String, Object> config = new LinkedHashMap<>();
			config.put("deploymentMode", "standalone");
			config.put("host", host);
			config.put("port", port);
			config.put("database", database);
			// mysql connector 的 CommonDbConfig 字段是 user（不是 username），
			// BeanMap.putAll 按 setter 名匹配，key 不对会静默忽略导致 user=null
			config.put("user", user);
			config.put("password", password);
			return new ConnSpec()
					.id(id)
					.name(id)
					.databaseType("mysql")
					.pdkHash("mysql-pdk-hash")
					// pdkType 必须是 "pdk"：引擎 HazelcastTaskService.createNode 按
					// "pdk".equals(connection.getPdkType()) 决定走 PDK 节点（带 TaskConfig），
					// 非 pdk 走旧引擎节点（无 TaskConfig → initExternalStorage NPE）
					.pdkType("pdk")
					.config(config);
		}

		/** MongoDB 连接（config key 与 mongodb connector 的 MongodbConfig 一致） */
		public static ConnSpec mongodb(String id, String host, int port, String user, String password, String database) {
			Map<String, Object> config = new LinkedHashMap<>();
			// MongodbConfig.isUri 默认 true：连接器只用 uri 建连（忽略 user/password），
			// 故带鉴权时必须把凭证内嵌进 uri（含 authSource=租户库 + directConnection，兼容单节点副本集）。
			config.put("uri", TaskFixture.mongoUri(host, port, user, password, database));
			config.put("host", host);
			config.put("port", port);
			config.put("database", database);
			if (StringUtils.isNotBlank(user)) {
				config.put("user", user);
				config.put("password", password);
			}
			return new ConnSpec()
					.id(id)
					.name(id)
					.databaseType("mongodb")
					.pdkHash("mongodb-pdk-hash")
					.pdkType("pdk")
					.config(config);
		}

		/** 基于完整 MongoDB URI 构造连接规格（自动经 MongoTestGate.withDatabase 注入目标 database，支持本地 rs0 与随机库名隔离）。 */
		public static ConnSpec mongodbUri(String id, String uri, String database) {
			String effectiveUri = StringUtils.isNotBlank(database)
					? io.tapdata.testsupport.MongoTestGate.withDatabase(uri, database)
					: uri;
			com.mongodb.ConnectionString cs = new com.mongodb.ConnectionString(effectiveUri);
			String host = "127.0.0.1";
			int port = 27017;
			if (!cs.getHosts().isEmpty()) {
				String first = cs.getHosts().get(0);
				int colon = first.lastIndexOf(':');
				if (colon > 0) {
					host = first.substring(0, colon);
					port = Integer.parseInt(first.substring(colon + 1));
				} else {
					host = first;
				}
			}
			Map<String, Object> config = new LinkedHashMap<>();
			config.put("isUri", true);
			config.put("uri", effectiveUri);
			config.put("host", host);
			config.put("port", port);
			config.put("database", database);
			return new ConnSpec()
					.id(id)
					.name(id)
					.databaseType("mongodb")
					.pdkHash("mongodb-pdk-hash")
					.pdkType("pdk")
					.config(config);
		}
	
		/**
		 * PostgreSQL 连接（config key 与 postgres connector 的 CommonDbConfig/PostgresConfig 一致：
		 * {@code host/port/database/schema/user/password}，其中账号字段是 {@code user} 而非 username）。
		 * <p>{@code databaseType} 取 {@code "postgres"}（= postgres-connector 注册 id、
		 * {@code spec_postgres.json} 的 {@code "id"} 与构件名 {@code postgres-connector}），
		 * <b>不是</b> dbforge 配置组名 {@code "postgresql"}（后者仅作连接配置分组，见 {@code cfg} 取值）；
		 * jarFile = {@code databaseType + "-connector-1.0-SNAPSHOT.jar"} 因此恰为 {@code postgres-connector-1.0-SNAPSHOT.jar}。
		 * <p>Postgres 的 schema 与 database 分离（不像 MySQL 库即命名空间），连接器读/写、建表
		 * 均落在 {@code schema}（缺省 {@code public}），故本工厂必须显式下发 schema。
		 */
		public static ConnSpec postgresql(String id, String host, int port, String user, String password, String database, String schema) {
			Map<String, Object> config = new LinkedHashMap<>();
			config.put("deploymentMode", "standalone");
			config.put("host", host);
			config.put("port", port);
			config.put("database", database);
			config.put("schema", StringUtils.isNotBlank(schema) ? schema : "public");
			config.put("user", user);
			config.put("password", password);
			return new ConnSpec()
					.id(id)
					.name(id)
					.databaseType("postgres")
					.pdkHash("postgres-pdk-hash")
					.pdkType("pdk")
					.config(config);
		}

		/** SQL Server（MSSQL）连接（{@code mssql-spec.json} 的 {@code id="sqlserver"}，制品为 {@code mssql-connector-1.0-SNAPSHOT.jar}）。 */
		public static ConnSpec sqlserver(String id, String host, int port, String user, String password, String database, String schema) {
			Map<String, Object> config = new LinkedHashMap<>();
			config.put("host", host);
			config.put("port", port);
			config.put("database", database);
			config.put("schema", StringUtils.isNotBlank(schema) ? schema : "dbo");
			config.put("user", user);
			config.put("password", password);
			config.put("cdcSolution", "CT");
			return new ConnSpec()
					.id(id)
					.name(id)
					.databaseType("sqlserver")
					.pdkHash("sqlserver-pdk-hash")
					.pdkType("pdk")
					.config(config);
		}

		/** 零外部数据库的内存虚拟 PDK 连接（配合 {@code FakePdkHub} 与 {@code MockTM.registerSyntheticJar}）。 */
		public static ConnSpec fakePdk(String id, String hubKey) {
			Map<String, Object> config = new LinkedHashMap<>();
			config.put("hubKey", hubKey);
			config.put("database", hubKey);
			return new ConnSpec()
					.id(id)
					.name(id)
					.databaseType(io.tapdata.engine.it.fakepdk.FakePdkHub.DATABASE_TYPE)
					.pdkHash(io.tapdata.engine.it.fakepdk.FakePdkHub.PDK_HASH)
					.pdkType("pdk")
					.config(config);
		}
	}

	/**
	 * 组装 MongoDB 连接串。有账号时把凭证内嵌进 uri，并带 {@code authSource=<database>}
	 * （dbforge 专属实例的租户账号建在该库、非 admin）与 {@code directConnection=true}
	 * （单节点副本集成员登记为集群内 localhost，直连可跳过拓扑发现）；无账号时返回裸串（本地免密）。
	 * <p>凭证字母表为 {@code [A-Za-z0-9]}（dbforge GeneratePassword），无需百分号转义。
	 */
	public static String mongoUri(String host, int port, String user, String password, String database) {
		if (StringUtils.isNotBlank(user)) {
			return "mongodb://" + user + ":" + password + "@" + host + ":" + port + "/" + database
					+ "?authSource=" + database + "&directConnection=true";
		}
		return "mongodb://" + host + ":" + port + "/" + database;
	}

	// ==================== 预置入口 ====================

	/**
	 * 预置任务运行所需全部 TM 侧数据并下发任务。
	 *
	 * @param runtime 已启动的引擎运行时
	 * @param taskDto 任务（TaskDtoBuilder 构造）
	 * @param source  源连接规格
	 * @param target  目标连接规格
	 * @param tables  源表名列表（与任务 DAG 的 tableNames 一致，为每张表生成模型）
	 */
	public static void prepare(EngineRuntime runtime, TaskDto taskDto, ConnSpec source, ConnSpec target, List<String> tables) {
		putConnections(runtime, source, target);
		putDatabaseTypes(runtime, source, target);
		putTransformAllParam(runtime, taskDto, source, target, tables);
	}

	/** 注册单个连接及其 DatabaseType 到 MockTM（upsert 语义，不覆盖其它已有连接，供 LoadSchemaRunner 等非任务 Runner 使用） */
	public static void registerConnection(EngineRuntime runtime, ConnSpec spec) {
		runtime.tm().upsert("Connections", buildConnectionDoc(spec));
		runtime.tm().upsert("DatabaseTypes", buildDatabaseTypeDoc(runtime, spec));
	}

	/** 灵活自定义表模型描述（支持自定义多列/复合主键/无主键/唯一索引/外键约束/分区元数据/物理列序/视图 {@code metaType="view"}）。 */
	public static final class TableModelSpec {
		public final String tableName;
		public final String metaType;
		public final List<Field> fields;
		public final List<TableIndex> indices;
		public final List<TapConstraint> constraints;
		public final TapPartition partitionInfo;
		public final String partitionMasterTableId;

		public TableModelSpec(String tableName, String metaType, List<Field> fields, List<TableIndex> indices) {
			this(tableName, metaType, fields, indices, Collections.emptyList(), null, null);
		}

		public TableModelSpec(
				String tableName,
				String metaType,
				List<Field> fields,
				List<TableIndex> indices,
				List<TapConstraint> constraints,
				TapPartition partitionInfo,
				String partitionMasterTableId) {
			this.tableName = tableName;
			this.metaType = StringUtils.isNotBlank(metaType) ? metaType : "table";
			this.fields = fields != null ? new ArrayList<>(fields) : new ArrayList<>();
			this.indices = indices != null ? new ArrayList<>(indices) : new ArrayList<>();
			this.constraints = constraints != null ? new ArrayList<>(constraints) : new ArrayList<>();
			this.partitionInfo = partitionInfo;
			this.partitionMasterTableId = partitionMasterTableId;
		}

		public static TableModelSpec table(String tableName, List<Field> fields) {
			return new TableModelSpec(tableName, "table", fields, Collections.emptyList());
		}

		public static TableModelSpec table(String tableName, List<Field> fields, List<TableIndex> indices) {
			return new TableModelSpec(tableName, "table", fields, indices);
		}

		public static TableModelSpec tableWithConstraints(
				String tableName, List<Field> fields, List<TableIndex> indices, List<TapConstraint> constraints) {
			return new TableModelSpec(tableName, "table", fields, indices, constraints, null, null);
		}

		public static TableModelSpec partitionTable(
				String tableName, List<Field> fields, TapPartition partitionInfo, String partitionMasterTableId) {
			return new TableModelSpec(tableName, "table", fields, Collections.emptyList(), Collections.emptyList(), partitionInfo, partitionMasterTableId);
		}

		public static TableModelSpec view(String viewName, List<Field> fields) {
			return new TableModelSpec(viewName, "view", fields, Collections.emptyList());
		}
	}

	/**
	 * 灵活任务预置入口：支持多连接（如一对多扇出、双向同步）与自定义表/视图模型（自定义列序、唯一索引、无主键等）。
	 *
	 * @param connections      所有涉及到的连接规格（源+全部目标）
	 * @param sourceNodeModels 源节点 id → 该节点下的自定义表/视图模型列表
	 */
	public static void prepareCustom(
			EngineRuntime runtime,
			TaskDto taskDto,
			List<ConnSpec> connections,
			Map<String, List<TableModelSpec>> sourceNodeModels) {
		ConnSpec[] specArr = connections.toArray(new ConnSpec[0]);
		putConnections(runtime, specArr);
		putDatabaseTypes(runtime, specArr);

		TransformerWsMessageDto wsMessageDto = new TransformerWsMessageDto();
		wsMessageDto.setTaskDto(taskDto);
		DAG.Options options = new DAG.Options();
		options.setBatchNum(20);
		wsMessageDto.setOptions(options);
		Map<String, DataSourceConnectionDto> dataSourceMap = buildDataSourceMap(specArr);
		Map<String, ConnSpec> specById = new LinkedHashMap<>();
		for (ConnSpec s : specArr) {
			specById.put(s.id, s);
		}
		List<MetadataInstancesDto> metadataList = new ArrayList<>();
		for (ConnSpec spec : specArr) {
			metadataList.add(buildDatabaseModel(spec, dataSourceMap.get(spec.id)));
		}
		for (Map.Entry<String, List<TableModelSpec>> entry : sourceNodeModels.entrySet()) {
			String nodeId = entry.getKey();
			String connId = resolveNodeConnectionId(taskDto, nodeId);
			DataSourceConnectionDto connDto = dataSourceMap.get(connId);
			for (TableModelSpec modelSpec : entry.getValue()) {
				MetadataInstancesDto tblDto = buildTableModel(
						modelSpec.tableName, modelSpec.metaType, connId, connDto,
						taskDto.getId().toHexString(), nodeId, modelSpec.fields);
				boolean hasPk = modelSpec.fields.stream().anyMatch(f -> Boolean.TRUE.equals(f.getPrimaryKey()));
				tblDto.setHasPrimaryKey(hasPk);
				if (!modelSpec.indices.isEmpty()) {
					tblDto.setIndices(modelSpec.indices);
				}
				if (!modelSpec.constraints.isEmpty()) {
					tblDto.setConstraints(modelSpec.constraints);
				}
				if (modelSpec.partitionInfo != null) {
					tblDto.setPartitionInfo(modelSpec.partitionInfo);
				}
				if (StringUtils.isNotBlank(modelSpec.partitionMasterTableId)) {
					tblDto.setPartitionMasterTableId(modelSpec.partitionMasterTableId);
				}
				metadataList.add(tblDto);
			}
		}
		wsMessageDto.setMetadataInstancesDtoList(metadataList);
		wsMessageDto.setDataSourceMap(dataSourceMap);
		wsMessageDto.setDefinitionDtoMap(buildDefinitionDtoMap(specArr));
		wsMessageDto.setUserId(EngineRuntime.DEFAULT_USER_ID);
		wsMessageDto.setUserName("engine-it");
		wsMessageDto.setTransformerDtoMap(new HashMap<>());

		runtime.tm().putTransformAllParam(taskDto.getId().toHexString(), runtime.toMap(wsMessageDto));
	}

	private static String resolveNodeConnectionId(TaskDto taskDto, String nodeId) {
		com.tapdata.tm.commons.dag.Node<?> node = TaskDtoBuilder.findNode(taskDto, nodeId);
		if (node instanceof DatabaseNode dbNode) {
			return dbNode.getConnectionId();
		}
		if (node instanceof TableNode tableNode) {
			return tableNode.getConnectionId();
		}
		throw new IllegalArgumentException("节点非数据源节点: " + nodeId);
	}

	private static MetadataInstancesDto buildDatabaseModel(ConnSpec spec, DataSourceConnectionDto connDto) {
		MetadataInstancesDto databaseDto = new MetadataInstancesDto();
		databaseDto.setId(new ObjectId(spec.id));
		databaseDto.setMetaType("database");
		databaseDto.setName(spec.name);
		databaseDto.setOriginalName(spec.name);
		databaseDto.setQualifiedName(MetaDataBuilderUtils.generateQualifiedName("database", connDto, null));
		databaseDto.setConnectionId(spec.id);
		databaseDto.setHasPrimaryKey(false);
		databaseDto.setFields(new ArrayList<>());
		SourceDto dbSourceDto = new SourceDto();
		dbSourceDto.set_id(spec.id);
		dbSourceDto.setName(spec.id);
		databaseDto.setSource(dbSourceDto);
		return databaseDto;
	}

	// ==================== Connections ====================

	private static void putConnections(EngineRuntime runtime, ConnSpec... specs) {
		for (ConnSpec spec : specs) {
			runtime.tm().upsert("Connections", buildConnectionDoc(spec));
		}
	}

	private static Map<String, Object> buildConnectionDoc(ConnSpec spec) {
		Map<String, Object> doc = new LinkedHashMap<>();
		doc.put("_id", spec.id);
		doc.put("id", spec.id);
		doc.put("name", spec.name);
		doc.put("connection_type", spec.connectionType != null ? spec.connectionType : "source_target");
		doc.put("database_type", spec.databaseType);
		doc.put("pdkHash", spec.pdkHash);
		doc.put("pdkType", spec.pdkType);
		doc.put("config", spec.config != null ? new LinkedHashMap<>(spec.config) : new LinkedHashMap<>());
		if (spec.heartbeatEnable != null) {
			doc.put("heartbeatEnable", spec.heartbeatEnable);
		}
		if (spec.capabilityIds != null && !spec.capabilityIds.isEmpty()) {
			List<Map<String, Object>> caps = new ArrayList<>();
			for (String capId : spec.capabilityIds) {
				Map<String, Object> cap = new LinkedHashMap<>();
				cap.put("id", capId);
				caps.add(cap);
			}
			doc.put("capabilities", caps);
		}
		return doc;
	}

	// ==================== DatabaseTypes ====================

	private static void putDatabaseTypes(EngineRuntime runtime, ConnSpec... specs) {
		for (ConnSpec spec : specs) {
			runtime.tm().upsert("DatabaseTypes", buildDatabaseTypeDoc(runtime, spec));
		}
	}

	private static Map<String, Object> buildDatabaseTypeDoc(ConnSpec spec) {
		return buildDatabaseTypeDoc(null, spec);
	}

	private static Map<String, Object> buildDatabaseTypeDoc(EngineRuntime runtime, ConnSpec spec) {
		Map<String, Object> doc = new LinkedHashMap<>();
		doc.put("_id", "dbtype-" + spec.databaseType);
		doc.put("id", "dbtype-" + spec.databaseType);
		doc.put("type", spec.databaseType);
		doc.put("name", spec.databaseType);
		doc.put("pdkId", spec.databaseType);
		doc.put("pdkHash", spec.pdkHash);
		doc.put("pdkType", spec.pdkType);
		// PdkUtil.createNode/downloadPdkFileIfNeed 需要 jarFile/jarRid，且 group/version
		// 必须与 connector jar MANIFEST（Implementation-Vendor/Implementation-Version）一致，
		// 否则 PDKIntegration 按 pdkId@group-vversion 匹配报 60004 Source not found。
		File preferredDir = (runtime != null && runtime.tm() != null) ? runtime.tm().getConnectorJarDir() : null;
		ConnectorArtifactMeta artifact = resolveConnectorArtifactMeta(spec.databaseType, preferredDir);
		doc.put("jarFile", artifact.jarFile);
		doc.put("jarRid", spec.pdkHash + "-jar");
		doc.put("group", artifact.group);
		doc.put("version", artifact.version);
		doc.put("buildNumber", 89);
		doc.put("scope", "public");
		doc.put("buildProfiles", Arrays.asList("DAAS", "CLOUD"));
		doc.put("supportTargetDatabaseType", Collections.singletonList(spec.databaseType));
		return doc;
	}

	private static final class ConnectorArtifactMeta {
		final String jarFile;
		final String group;
		final String version;

		ConnectorArtifactMeta(String jarFile, String group, String version) {
			this.jarFile = jarFile;
			this.group = group;
			this.version = version;
		}
	}

	private static ConnectorArtifactMeta resolveConnectorArtifactMeta(String databaseType, File preferredDir) {
		String jarPrefix = normalizeJarPrefix(databaseType);
		String defaultJarFile = jarPrefix + "-connector-1.0-SNAPSHOT.jar";
		if ("fake-pdk".equalsIgnoreCase(databaseType)) {
			return new ConnectorArtifactMeta(defaultJarFile, "io.tapdata", "1.0-SNAPSHOT");
		}
		File jar = resolveConnectorJarFile(databaseType, preferredDir);
		if (jar == null || !jar.isFile()) {
			return new ConnectorArtifactMeta(defaultJarFile, "io.tapdata", "1.0-SNAPSHOT");
		}
		String group = "io.tapdata";
		String version = "1.0-SNAPSHOT";
		try (JarFile jf = new JarFile(jar)) {
			Manifest manifest = jf.getManifest();
			if (manifest != null) {
				Attributes attrs = manifest.getMainAttributes();
				String vendor = attrs.getValue("Implementation-Vendor");
				if (StringUtils.isNotBlank(vendor)) {
					group = vendor.trim();
				}
				String implVer = attrs.getValue("Implementation-Version");
				if (StringUtils.isBlank(implVer)) {
					implVer = attrs.getValue("Version");
				}
				if (StringUtils.isNotBlank(implVer)) {
					version = implVer.trim();
				}
			}
		} catch (Exception ignored) {
			// 读 MANIFEST 失败时保留默认坐标，不阻断测试预置
		}
		return new ConnectorArtifactMeta(jar.getName(), group, version);
	}

	private static String normalizeJarPrefix(String databaseType) {
		if ("sqlserver".equalsIgnoreCase(databaseType)) {
			return "mssql";
		}
		if ("postgresql".equalsIgnoreCase(databaseType)) {
			return "postgres";
		}
		return databaseType;
	}

	// ==================== transformAllParam ====================

	private static void putTransformAllParam(EngineRuntime runtime, TaskDto taskDto, ConnSpec source, ConnSpec target, List<String> tables) {
		TransformerWsMessageDto wsMessageDto = new TransformerWsMessageDto();
		wsMessageDto.setTaskDto(taskDto);
		// batchNum 必须 > 0：DatabaseNode.transformSchema 用 ListUtils.partition(tables, batchNum) 分批加载模型
		DAG.Options options = new DAG.Options();
		options.setBatchNum(20);
		wsMessageDto.setOptions(options);
		Map<String, DataSourceConnectionDto> dataSourceMap = buildDataSourceMap(source, target);
		wsMessageDto.setMetadataInstancesDtoList(buildMetadataInstances(taskDto, source, target, tables, dataSourceMap));
		wsMessageDto.setDataSourceMap(dataSourceMap);
		wsMessageDto.setDefinitionDtoMap(buildDefinitionDtoMap(source, target));
		wsMessageDto.setUserId(EngineRuntime.DEFAULT_USER_ID);
		wsMessageDto.setUserName("engine-it");
		wsMessageDto.setTransformerDtoMap(new HashMap<>());

		String taskId = taskDto.getId().toHexString();
		runtime.tm().putTransformAllParam(taskId, runtime.toMap(wsMessageDto));
	}

	private static List<MetadataInstancesDto> buildMetadataInstances(TaskDto taskDto, ConnSpec source, ConnSpec target, List<String> tables,
			Map<String, DataSourceConnectionDto> dataSourceMap) {
		List<String> dataNodeIds = taskDto.getDag().getNodes().stream()
				.filter(n -> n instanceof DatabaseNode || n instanceof TableNode)
				.map(com.tapdata.tm.commons.dag.Element::getId)
				.collect(java.util.stream.Collectors.toList());
		if (dataNodeIds.isEmpty()) {
			throw new IllegalStateException("Not found source node in task dag");
		}
		// 源节点 id：DAGDataEngineServiceImpl.initializeModel 按 metadataInstances.nodeId 分组
		// 把模型放入 tapTableMapHashMap（key=节点 id），HazelcastTaskService.getTapTableMap 按 node.getId() 取
		String sourceNodeId = dataNodeIds.get(0);
		List<MetadataInstancesDto> result = new ArrayList<>();
		// database 类型模型：createOrUpdateSchemaForDataNode 按 generateQualifiedName("database",
		// dataSource, null)="CONN_"+connId 从 metadataMap 查找，缺了会直接返回空模型列表
		// （sourceType 保持默认 SOURCE，不参与 initializeModel 的 VIRTUAL 过滤）；
		// 源/目标两个连接的 database 模型都需要（目标节点的 saveSchema 同样走该逻辑）
		for (ConnSpec spec : new ConnSpec[]{source, target}) {
			MetadataInstancesDto databaseDto = new MetadataInstancesDto();
			databaseDto.setId(new ObjectId(spec.id));
			databaseDto.setMetaType("database");
			databaseDto.setName(spec.name);
			databaseDto.setOriginalName(spec.name);
			// pdkType=pdk 时 qualifiedName 按 generatePdkQualifiedName 公式生成（与引擎侧
			// createOrUpdateSchemaForDataNode 的 metadataMap.get(...) 查找 key 保持一致）
			databaseDto.setQualifiedName(MetaDataBuilderUtils.generateQualifiedName("database", dataSourceMap.get(spec.id), null));
			databaseDto.setConnectionId(spec.id);
			databaseDto.setHasPrimaryKey(false);
			databaseDto.setFields(new ArrayList<>());
			SourceDto dbSourceDto = new SourceDto();
			dbSourceDto.set_id(spec.id);
			dbSourceDto.setName(spec.id);
			databaseDto.setSource(dbSourceDto);
			result.add(databaseDto);
		}
		for (String table : tables) {
			// 只需源侧模型：目标侧字段类型由引擎在模型推演阶段（DAGDataServiceImpl.processFieldToDB）
			// 依据目标库 DataSourceDefinitionDto.expression（connector spec 的 dataTypes 类型映射规则）
			// 从源的 TapType 推导得出——见 buildDefinitionDtoMap。缺 expression 会导致目标字段 dataType
			// 为空、JDBC 目标自动建表生成空列 DDL（Mongo 目标 schemaless 不建表，故不触发）。
			result.add(buildTableModel(
					table, "table", source.id, dataSourceMap.get(source.id),
					taskDto.getId().toHexString(), sourceNodeId, defaultTableFields(source.databaseType)));
		}
		return result;
	}

	/** 构造一个表级模型（sourceType=VIRTUAL，qualifiedName 严格对齐生产 MetaDataBuilderUtils 公式，确保运行中 DDL 重推演精准命中） */
	private static MetadataInstancesDto buildTableModel(
			String table, String metaType, String connId, DataSourceConnectionDto connDto,
			String taskIdHex, String nodeId, List<Field> fields) {
		String effectiveMetaType = StringUtils.isNotBlank(metaType) ? metaType : "table";
		MetadataInstancesDto dto = new MetadataInstancesDto();
		dto.setId(new ObjectId());
		dto.setMetaType(effectiveMetaType);
		dto.setName(table);
		dto.setOriginalName(table);
		String qualifiedName = (connDto != null && StringUtils.isNotBlank(taskIdHex))
				? MetaDataBuilderUtils.generateQualifiedName(effectiveMetaType, connDto, table, taskIdHex)
				: (connId + "." + table);
		dto.setQualifiedName(qualifiedName);
		dto.setConnectionId(connId);
		// 引擎侧 initializeModel 只处理 sourceType=VIRTUAL 的模型（deriveSchema 引擎推导链路）
		dto.setSourceType(SourceTypeEnum.VIRTUAL.name());
		dto.setNodeId(nodeId);
		dto.setHasPrimaryKey(true);
		if (fields != null && connDto != null && StringUtils.isNotBlank(connDto.getDatabase_type())) {
			for (Field f : fields) {
				if (f != null && StringUtils.isBlank(f.getSourceDbType())) {
					f.setSourceDbType(connDto.getDatabase_type());
				}
			}
		}
		dto.setFields(fields);
		SourceDto sourceDto = new SourceDto();
		sourceDto.set_id(connId);
		sourceDto.setName(connId);
		dto.setSource(sourceDto);
		return dto;
	}

	/** 冒烟级表结构：id INT 主键自增 + name VARCHAR（按源库方言对齐 connector spec dataTypes） */
	public static List<Field> defaultTableFields() {
		return defaultTableFields("mysql");
	}

	public static List<Field> defaultTableFields(String sourceDatabaseType) {
		// tapType 必须是 TapType 的 JSON 字符串（如 {"type":8} = TapNumber、{"type":10} = TapString）：
		// PdkSchemaConvert.toPdk 用 getClassByJson 解析 type 字节再反序列化 TapType，
		// 传裸字符串（如 "INT"）会在 JsonUtil.parseJsonUseJackson 处抛 JsonParseException，
		// 导致该字段被跳过（引擎侧 nameFieldMap 为空 → CommonDbConnector.getSelectSql
		// 生成 "select `` from ..." 语法错误）
		boolean isPg = "postgres".equalsIgnoreCase(sourceDatabaseType) || "postgresql".equalsIgnoreCase(sourceDatabaseType);
		boolean isFake = io.tapdata.engine.it.fakepdk.FakePdkHub.DATABASE_TYPE.equalsIgnoreCase(sourceDatabaseType);
		String idType = isPg ? "integer" : "INT";
		String nameType = isFake ? "STRING" : (isPg ? "character varying(64)" : "VARCHAR(64)");
		Field id = field("id", idType, "{\"type\":8}", true);
		id.setPrimaryKeyPosition(1);
		Field name = field("name", nameType, "{\"type\":10}", false);
		return Arrays.asList(id, name);
	}

	public static Field field(String fieldName, String dataType, String tapType, boolean primaryKey) {
		return field(fieldName, dataType, tapType, primaryKey, 0);
	}

	/** 构造一个带物理列序（{@code columnPosition}，1-based）的模型字段。 */
	public static Field field(String fieldName, String dataType, String tapType, boolean primaryKey, int columnPosition) {
		Field field = new Field();
		field.setFieldName(fieldName);
		field.setOriginalFieldName(fieldName);
		field.setDataType(dataType);
		field.setPureDataType(dataType);
		field.setTapType(tapType);
		field.setPrimaryKey(primaryKey);
		field.setIsNullable(!primaryKey);
		field.setDeleted(false);
		if (columnPosition > 0) {
			field.setColumnPosition(columnPosition);
		}
		return field;
	}

	private static Map<String, DataSourceConnectionDto> buildDataSourceMap(ConnSpec... specs) {
		Map<String, DataSourceConnectionDto> map = new HashMap<>();
		for (ConnSpec spec : specs) {
			DataSourceConnectionDto dto = new DataSourceConnectionDto();
			// id 必须可转 ObjectId：generateQualifiedName 用 getId().toHexString() 拼 qualifiedName
			dto.setId(new ObjectId(spec.id));
			dto.setName(spec.name);
			dto.setConnection_type(spec.connectionType != null ? spec.connectionType : "source_target");
			dto.setDatabase_type(spec.databaseType);
			dto.setPdkHash(spec.pdkHash);
			dto.setPdkType(spec.pdkType);
			// definition* 字段必须与 definitionDtoMap 一致：引擎侧 createOrUpdateSchemaForDataNode
			// 先 setDefinition* 再用 generateQualifiedName 计算 database 模型 qualifiedName，
			// 预置侧不设置会导致两侧 key 不一致（pdk 分支走 generatePdkQualifiedName 公式）
			dto.setDefinitionPdkId(spec.pdkHash + "-pdk");
			dto.setDefinitionGroup("io.tapdata");
			dto.setDefinitionVersion("1.0.0");
			dto.setConfig(spec.config != null ? new LinkedHashMap<>(spec.config) : new LinkedHashMap<>());
			// 模型推演拼接 qualifiedName 需要 database_name（mysql）/database_uri（mongodb）
			Object database = spec.config != null ? spec.config.get("database") : null;
			if (database != null) {
				dto.setDatabase_name(String.valueOf(database));
			}
			if ("mongodb".equals(spec.databaseType) && spec.config != null) {
				Object uriVal = spec.config.get("uri");
				dto.setDatabase_uri(uriVal != null ? String.valueOf(uriVal)
						: "mongodb://" + spec.config.get("host") + ":" + spec.config.get("port") + "/" + database);
			}
			if (spec.heartbeatEnable != null) {
				dto.setHeartbeatEnable(spec.heartbeatEnable);
			}
			if (spec.capabilityIds != null && !spec.capabilityIds.isEmpty()) {
				List<io.tapdata.pdk.apis.entity.Capability> caps = new ArrayList<>();
				for (String capId : spec.capabilityIds) {
					caps.add(io.tapdata.pdk.apis.entity.Capability.create(capId));
				}
				dto.setCapabilities(caps);
			}
			map.put(spec.id, dto);
		}
		return map;
	}

	private static Map<String, DataSourceDefinitionDto> buildDefinitionDtoMap(ConnSpec... specs) {
		Map<String, DataSourceDefinitionDto> map = new HashMap<>();
		for (ConnSpec spec : specs) {
			DataSourceDefinitionDto dto = new DataSourceDefinitionDto();
			dto.setPdkHash(spec.pdkHash);
			dto.setPdkType(spec.pdkType);
			dto.setPdkId(spec.pdkHash + "-pdk");
			dto.setName(spec.databaseType);
			dto.setType(spec.databaseType);
			dto.setVersion("1.0.0");
			dto.setGroup("io.tapdata");
			dto.setBuildNumber(1);
			dto.setTags(new ArrayList<>());
			// JDBC 目标（如 postgres）自动建表时，引擎 DAGDataServiceImpl.processFieldToDB 依赖
			// definitionDto.expression（connector spec 的 dataTypes：TapType → 目标库原生类型映射规则）
			// 把源字段 TapType 映射为目标原生 dataType；缺 expression 时 convert 产出 null dataType
			// → 建表空列 DDL。从本地仓库的 connector jar 里读取 spec json 的 dataTypes 作为表达式，
			// 与生产 TM 从 connector 注册时写入 DatabaseTypes.expression 保持一致。
			// schemaless 连接器（mongodb）spec 无 dataTypes，返回 null 保持原有行为不受影响。
			String expression = loadConnectorTypeMappingExpression(spec.databaseType);
			if (StringUtils.isNotBlank(expression)) {
				dto.setExpression(expression);
			}
			// getDataSource 按 database_type 取 definitionDto（非 pdkHash）
			map.put(spec.databaseType, dto);
		}
		return map;
	}

	/** 读 connector jar 里 spec json 的 dataTypes（类型映射表达式），供 JDBC 目标建表类型推导使用 */
	@SuppressWarnings("unchecked")
	private static String loadConnectorTypeMappingExpression(String databaseType) {
		if (io.tapdata.engine.it.fakepdk.FakePdkHub.DATABASE_TYPE.equalsIgnoreCase(databaseType)) {
			return io.tapdata.engine.it.fakepdk.FakePdkHub.SPEC_DATA_TYPES_JSON;
		}
		File jar = resolveConnectorJarFile(databaseType);
		if (jar == null || !jar.isFile()) {
			return null;
		}
		try (ZipFile zip = new ZipFile(jar)) {
			Enumeration<? extends ZipEntry> entries = zip.entries();
			while (entries.hasMoreElements()) {
				ZipEntry entry = entries.nextElement();
				String name = entry.getName();
				// 只认 jar 根目录下的 spec json（命名不一：postgres 为 spec_postgres.json、mysql 为 mysql-spec.json）
				if (entry.isDirectory() || name.contains("/") || !name.toLowerCase().endsWith(".json") || !name.toLowerCase().contains("spec")) {
					continue;
				}
				Map<String, Object> spec;
				try (java.io.InputStream in = zip.getInputStream(entry)) {
					spec = CONNECTOR_SPEC_MAPPER.readValue(in, Map.class);
				}
				Object dataTypes = spec == null ? null : spec.get("dataTypes");
				if (dataTypes instanceof Map && !((Map<?, ?>) dataTypes).isEmpty()) {
					return CONNECTOR_SPEC_MAPPER.writeValueAsString(dataTypes);
				}
			}
		} catch (Exception e) {
			// 读不到就返回 null（不阻断预置，保持无 expression 的原有行为）
		}
		return null;
	}

	/** 定位 connector jar（优先指定目录 / RealConnectorGate 三级查找并按体积选 Shaded Fat JAR） */
	private static File resolveConnectorJarFile(String databaseType) {
		return resolveConnectorJarFile(databaseType, null);
	}

	private static File resolveConnectorJarFile(String databaseType, File preferredDir) {
		String prefix = normalizeJarPrefix(databaseType);
		if (preferredDir != null && preferredDir.isDirectory()) {
			File inDir = findLargestConnectorJar(preferredDir, prefix);
			if (inDir != null) {
				return inDir;
			}
		}
		java.util.Optional<java.nio.file.Path> resolved = RealConnectorGate.resolveConnectorJar(databaseType);
		if (resolved.isPresent()) {
			return resolved.get().toFile();
		}
		String m2Home = System.getenv("M2_HOME");
		String m2Repo = (m2Home != null && !m2Home.isEmpty()) ? m2Home + "/repository"
				: System.getProperty("user.home") + "/.m2/repository";
		File typeDir = new File(m2Repo, "io/tapdata/" + prefix + "-connector");
		return findLargestConnectorJar(typeDir, prefix);
	}

	private static File findLargestConnectorJar(File root, String prefix) {
		if (root == null || !root.isDirectory()) {
			return null;
		}
		String expectedPrefix = prefix.toLowerCase(java.util.Locale.ROOT) + "-connector";
		try (java.util.stream.Stream<java.nio.file.Path> stream = java.nio.file.Files.walk(root.toPath(), 4)) {
			return stream
					.filter(java.nio.file.Files::isRegularFile)
					.map(java.nio.file.Path::toFile)
					.filter(f -> {
						String name = f.getName().toLowerCase(java.util.Locale.ROOT);
						return name.endsWith(".jar")
								&& name.startsWith(expectedPrefix)
								&& !name.endsWith("-sources.jar")
								&& !name.endsWith("-javadoc.jar")
								&& !name.endsWith("-tests.jar")
								&& !name.startsWith("original-");
					})
					.sorted((a, b) -> Long.compare(b.length(), a.length()))
					.findFirst()
					.orElse(null);
		} catch (Exception ignored) {
			return null;
		}
	}
}
