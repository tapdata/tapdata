package io.tapdata.engine.it;

import com.tapdata.constant.ConnectionUtil;
import com.tapdata.entity.Connections;
import com.tapdata.entity.DatabaseTypeEnum;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.mongo.HttpClientMongoOperator;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.validator.ConnectionValidateResult;
import com.tapdata.validator.ConnectionValidator;
import io.tapdata.Runnable.LoadSchemaRunner;
import io.tapdata.common.utils.StopWatch;
import io.tapdata.entity.logger.TapLog;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.flow.engine.V2.index.TwoDbRedline;
import io.tapdata.flow.engine.V2.task.preview.TaskPreviewResultVO;
import io.tapdata.flow.engine.V2.task.preview.TaskPreviewService;
import io.tapdata.flow.engine.V2.util.PdkUtil;
import io.tapdata.pdk.apis.functions.PDKMethod;
import io.tapdata.pdk.core.api.ConnectionNode;
import io.tapdata.pdk.core.api.PDKIntegration;
import io.tapdata.pdk.core.monitor.PDKInvocationMonitor;
import io.tapdata.services.CatchDataService;
import io.tapdata.services.JSProcessNodeTestRunService;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * 引擎非任务 Runner 专项底座（服务 {@code ENG-17} 全部 6 个子模块 / 72 条用例）。
 *
 * <p>统一包装 6 类非同步任务入口（均可直接对接零外库 {@code Fake-PDK} 或真实 Mongo/PG 连接器）：
 * <ol>
 *   <li>{@link #testConnection(TaskFixture.ConnSpec)}：连接测试 3 态校验（{@link ConnectionValidator}）；</li>
 *   <li>{@link #discoverSchema(TaskFixture.ConnSpec, List, int)}：PDK 模型发现（{@code ConnectionNode#discoverSchema}）；</li>
 *   <li>{@link #runLoadSchema(TaskFixture.ConnSpec, String, String)}：全量/部分刷新模型上报（{@link LoadSchemaRunner}）；</li>
 *   <li>{@link #previewTask(TaskDto, List, int)}：实时数据预览引擎（{@link TaskPreviewService}）；</li>
 *   <li>{@link #testRunJsNode(Map, String)}：脚本节点试运行（{@link JSProcessNodeTestRunService}）；</li>
 *   <li>{@link #catchData()} 与 {@link #assertTwoDbRedline(String, String)}：在线抓包与两库红线断言。</li>
 * </ol>
 */
public final class EngineNonTaskRunnerHarness {

    private final EngineRuntime runtime;

    public EngineNonTaskRunnerHarness(EngineRuntime runtime) {
        this.runtime = runtime;
    }

    public static EngineNonTaskRunnerHarness on(EngineFeatureHarness harness) {
        return new EngineNonTaskRunnerHarness(harness.runtime());
    }

    public static EngineNonTaskRunnerHarness on(EngineRuntime runtime) {
        return new EngineNonTaskRunnerHarness(runtime);
    }

    /** 1. 注册连接、下载加载 PDK 连接器并执行真实 {@link ConnectionValidator#testPdkConnection}（覆盖 ENG-17.1）。 */
    public ConnectionValidateResult testConnection(TaskFixture.ConnSpec spec) {
        PreparedPdk pdk = preparePdk(spec);
        return ConnectionValidator.testPdkConnection(pdk.connections, pdk.dbType);
    }

    /** 2. 通过真实 PDK {@link ConnectionNode} 执行 {@code discoverSchema} 并返回模型表列表（覆盖 ENG-17.2）。 */
    public List<TapTable> discoverSchema(TaskFixture.ConnSpec spec, List<String> tableFilter, int batchSize) throws Throwable {
        PreparedPdk pdk = preparePdk(spec);
        String associateId = "non-task-discover-" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        ConnectionNode node = PDKIntegration.createConnectionConnectorBuilder()
                .withConnectionConfig(DataMap.create(pdk.connections.getConfig()))
                .withGroup(pdk.dbType.getGroup())
                .withPdkId(pdk.dbType.getPdkId())
                .withAssociateId(associateId)
                .withVersion(pdk.dbType.getVersion())
                .withLog(new TapLog())
                .build();
        Throwable primaryFailure = null;
        try {
            PdkUtil.populateConnectionInfo(node.getConnectionContext(), pdk.connections);
            PDKInvocationMonitor.invoke(node, PDKMethod.INIT, node::connectorInit, "Init PDK", "EngineNonTaskRunnerHarness");
            List<TapTable> discovered = new ArrayList<>();
            node.discoverSchema(tableFilter, batchSize > 0 ? batchSize : 100, batch -> {
                if (batch != null) {
                    discovered.addAll(batch);
                }
            });
            return discovered;
        } catch (Throwable t) {
            primaryFailure = t;
            throw t;
        } finally {
            Throwable cleanupFailure = null;
            try {
                PDKInvocationMonitor.invoke(node, PDKMethod.STOP, node::connectorStop, "Stop PDK", "EngineNonTaskRunnerHarness");
            } catch (Throwable t) {
                cleanupFailure = t;
            }
            try {
                PDKIntegration.releaseAssociateId(associateId);
            } catch (Throwable t) {
                if (cleanupFailure == null) {
                    cleanupFailure = t;
                } else {
                    cleanupFailure.addSuppressed(t);
                }
            }
            if (cleanupFailure != null) {
                if (primaryFailure != null) {
                    primaryFailure.addSuppressed(cleanupFailure);
                } else {
                    throw new IllegalStateException("清理连接器资源失败: " + associateId, cleanupFailure);
                }
            }
        }
    }

    /** 3. 执行完整 {@link LoadSchemaRunner} 并返回 MockTM 截获的上报表名与部分刷新次数（覆盖 ENG-17.2）。 */
    public LoadSchemaOutcome runLoadSchema(TaskFixture.ConnSpec spec, String schemaVersion, String partialUpdateFilter) {
        PreparedPdk pdk = preparePdk(spec);
        runtime.tm().clearReportedSchemaTables(spec.id);
        if (schemaVersion != null) {
            runtime.tm().updateField("Connections", spec.id, "schemaVersion", schemaVersion);
            pdk.connections.setPartialUpdateWithSchemaVersion(schemaVersion);
        }
        if (partialUpdateFilter != null) {
            pdk.connections.setPartialUpdateFilter(partialUpdateFilter);
        }
        ClientMongoOperator operator = runtime.getBean(ClientMongoOperator.class);
        LoadSchemaRunner runner = new LoadSchemaRunner(pdk.connections, operator, 100);
        runner.run();
        List<String> reported = runtime.tm().getReportedSchemaTables(spec.id);
        int partialHits = runtime.tm().getPartialSchemaUpdateCount(spec.id);
        return new LoadSchemaOutcome(reported != null ? reported : Collections.emptyList(), partialHits);
    }

    /** 4. 调用实时数据预览引擎 {@link TaskPreviewService#previewTask}（覆盖 ENG-17.4）。 */
    public TaskPreviewResultVO previewTask(TaskDto taskDto, List<String> includeNodeIds, int previewRows) {
        TaskPreviewService service = runtime.getBean(TaskPreviewService.class);
        StopWatch sw = StopWatch.create(taskDto.getName() != null ? taskDto.getName() : "it-preview");
        return service.previewTask(taskDto, includeNodeIds != null ? includeNodeIds : Collections.emptyList(), previewRows, sw);
    }

    /** 5. 调用 JS 加工节点试运行服务 {@link JSProcessNodeTestRunService#testRun}（覆盖 ENG-17.3）。 */
    public Object testRunJsNode(Map<String, Object> events, String nodeId) {
        JSProcessNodeTestRunService service = runtime.getBean(JSProcessNodeTestRunService.class);
        return service.testRun(events, nodeId);
    }

    /** 6a. 获取在线抓包服务 {@link CatchDataService}（覆盖 ENG-17.6）。 */
    public CatchDataService catchData() {
        return runtime.getBean(CatchDataService.class);
    }

    /** 6b. 触发服务型索引两库红线断言（覆盖 ENG-17.5，同库即抛 {@code TwoDbRedlineViolationException}）。 */
    public void assertTwoDbRedline(String targetUserDbUri, String platformMongoUri) {
        TwoDbRedline.assertTargetIsUserDb(targetUserDbUri, platformMongoUri);
    }

    private PreparedPdk preparePdk(TaskFixture.ConnSpec spec) {
        TaskFixture.registerConnection(runtime, spec);
        ClientMongoOperator operator = runtime.getBean(ClientMongoOperator.class);
        DatabaseTypeEnum.DatabaseType dbType = ConnectionUtil.getDatabaseType(operator, spec.pdkHash);
        PdkUtil.downloadPdkFileIfNeed((HttpClientMongoOperator) operator, dbType.getPdkHash(), dbType.getJarFile(), dbType.getJarRid());
        Connections conn = new Connections();
        conn.setId(spec.id);
        conn.setName(spec.name != null ? spec.name : spec.id);
        conn.setDatabase_type(spec.databaseType);
        conn.setPdkType(spec.pdkType);
        conn.setPdkHash(spec.pdkHash);
        conn.setConnection_type(spec.connectionType != null ? spec.connectionType : "source_target");
        conn.setConfig(spec.config != null ? new LinkedHashMap<>(spec.config) : new LinkedHashMap<>());
        return new PreparedPdk(conn, dbType);
    }

    private record PreparedPdk(Connections connections, DatabaseTypeEnum.DatabaseType dbType) {
    }

    public record LoadSchemaOutcome(List<String> reportedTables, int partialSchemaUpdateCount) {
    }
}
