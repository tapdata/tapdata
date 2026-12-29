package com.tapdata.tm.it.harness;

import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.UnwindModel;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.AddDateFieldProcessorNode;
import com.tapdata.tm.commons.dag.process.CacheLookupProcessorNode;
import com.tapdata.tm.commons.dag.process.CustomProcessorNode;
import com.tapdata.tm.commons.dag.process.DateProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldAddDelProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldCalcProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldModTypeFilterNode;
import com.tapdata.tm.commons.dag.process.FieldModTypeProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldRenameProcessorNode;
import com.tapdata.tm.commons.dag.process.HuaweiDrsKafkaConvertorNode;
import com.tapdata.tm.commons.dag.process.JoinProcessorNode;
import com.tapdata.tm.commons.dag.process.JsProcessorNode;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.dag.process.MigrateAddDateFieldProcessorNode;
import com.tapdata.tm.commons.dag.process.MigrateDateProcessorNode;
import com.tapdata.tm.commons.dag.process.MigrateFieldRenameProcessorNode;
import com.tapdata.tm.commons.dag.process.MigrateJsProcessorNode;
import com.tapdata.tm.commons.dag.process.MigrateTypeFilterProcessorNode;
import com.tapdata.tm.commons.dag.process.MigrateUnionProcessorNode;
import com.tapdata.tm.commons.dag.process.RowFilterProcessorNode;
import com.tapdata.tm.commons.dag.process.StandardJsProcessorNode;
import com.tapdata.tm.commons.dag.process.StandardMigrateJsProcessorNode;
import com.tapdata.tm.commons.dag.process.TableRenameProcessNode;
import com.tapdata.tm.commons.dag.process.UnwindProcessNode;
import com.tapdata.tm.commons.task.dto.Dag;
import org.bson.Document;
import org.bson.types.ObjectId;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * TM 侧 DAG、Relmig 导入包与存量漂移历史 BSON 测试工厂
 * （服务 {@code TM-02.3/02.4} 节点模型推演、{@code TM-04.4} Relmig 解析、{@code TM-20.2} 存量升级兼容）。
 */
public final class TmDagAndMetadataFixture {

    private TmDagAndMetadataFixture() {
    }

    /** 生成包含全部 17 类同步（sync）加工节点的线性单表 DAG，供 {@code TM-02.1/02.3} 参数化推演与序列化保真验证。 */
    public static DAG buildAllSyncProcessorsDag(String sourceConnId, String targetConnId) {
        List<Node> nodes = new ArrayList<>();
        TableNode src = new TableNode();
        src.setId("src-1");
        src.setName("src-table");
        src.setConnectionId(sourceConnId);
        src.setTableName("orders");
        nodes.add(src);

        nodes.add(named(new FieldRenameProcessorNode(), "p-field-rename"));
        nodes.add(named(new FieldAddDelProcessorNode(), "p-field-add-del"));
        nodes.add(named(new FieldProcessorNode(), "p-field-edit"));
        nodes.add(named(new FieldModTypeProcessorNode(), "p-field-mod-type"));
        nodes.add(named(new FieldCalcProcessorNode(), "p-field-calc"));
        nodes.add(named(new FieldModTypeFilterNode(), "p-type-filter"));
        nodes.add(named(new DateProcessorNode(), "p-date"));
        nodes.add(named(new AddDateFieldProcessorNode(), "p-add-date"));
        nodes.add(named(new RowFilterProcessorNode(), "p-row-filter"));
        nodes.add(named(new StandardJsProcessorNode(), "p-std-js"));
        nodes.add(named(new JsProcessorNode(), "p-enh-js"));
        nodes.add(named(new CacheLookupProcessorNode(), "p-cache-lookup"));
        nodes.add(named(new CustomProcessorNode(), "p-custom"));
        nodes.add(named(new HuaweiDrsKafkaConvertorNode(), "p-huawei-drs"));
        nodes.add(named(new MergeTableNode(), "p-merge"));
        nodes.add(named(new JoinProcessorNode(), "p-join"));
        UnwindProcessNode unwind = new UnwindProcessNode();
        unwind.setId("p-unwind");
        unwind.setName("p-unwind");
        unwind.setPath("items");
        unwind.setUnwindModel(UnwindModel.FLATTEN);
        nodes.add(unwind);

        TableNode tgt = new TableNode();
        tgt.setId("tgt-1");
        tgt.setName("tgt-table");
        tgt.setConnectionId(targetConnId);
        tgt.setTableName("orders_out");
        nodes.add(tgt);

        return chainToDag(nodes);
    }

    /** 生成包含全部 8 类迁移（migrate）加工节点的线性库级 DAG，供 {@code TM-02.4} 推演与反序列化验证。 */
    public static DAG buildAllMigrateProcessorsDag(String sourceConnId, String targetConnId, List<String> tables) {
        List<Node> nodes = new ArrayList<>();
        DatabaseNode src = new DatabaseNode();
        src.setId("m-src");
        src.setName("m-src");
        src.setConnectionId(sourceConnId);
        src.setTableNames(new ArrayList<>(tables));
        nodes.add(src);

        nodes.add(named(new TableRenameProcessNode(), "mp-table-rename"));
        nodes.add(named(new MigrateFieldRenameProcessorNode(), "mp-field-rename"));
        nodes.add(named(new MigrateTypeFilterProcessorNode(), "mp-type-filter"));
        nodes.add(named(new MigrateDateProcessorNode(), "mp-date"));
        MigrateAddDateFieldProcessorNode addDate = new MigrateAddDateFieldProcessorNode();
        addDate.setType("migrate_add_date_field_processor");
        addDate.setId("mp-add-date");
        addDate.setName("mp-add-date");
        addDate.setDateFieldName("etl_ts");
        nodes.add(addDate);
        nodes.add(named(new StandardMigrateJsProcessorNode(), "mp-std-js"));
        nodes.add(named(new MigrateJsProcessorNode(), "mp-enh-js"));
        nodes.add(named(new MigrateUnionProcessorNode(), "mp-union"));

        DatabaseNode tgt = new DatabaseNode();
        tgt.setId("m-tgt");
        tgt.setName("m-tgt");
        tgt.setConnectionId(targetConnId);
        nodes.add(tgt);

        return chainToDag(nodes);
    }

    /** 构造最小合法 MongoDB Relational Migrator (.relmig v1.3) 样本文件字节（供 {@code TM-04.4} 解析测试）。 */
    public static byte[] minimalRelmigV13Bytes(String projectName, String sourceTable, String targetCollection) {
        String json = """
                {
                  "version": "1.3.0",
                  "project": {
                    "name": "%s",
                    "content": {
                      "collections": {
                        "col-1": { "id": "col-1", "name": "%s" }
                      },
                      "mappings": {
                        "map-1": {
                          "id": "map-1",
                          "collectionId": "col-1",
                          "tableId": "tbl-1",
                          "name": "%s"
                        }
                      }
                    }
                  },
                  "schema": {
                    "tables": {
                      "tbl-1": { "id": "tbl-1", "name": "%s", "schema": "public" }
                    }
                  },
                  "queries": []
                }
                """.formatted(projectName, targetCollection, sourceTable, sourceTable);
        return json.getBytes(StandardCharsets.UTF_8);
    }

    /** 构造损坏的 .relmig 字节流（用于 {@code TM-04.4} 异常拒收负例）。 */
    public static byte[] corruptRelmigBytes() {
        return "{not-valid-relmig-json".getBytes(StandardCharsets.UTF_8);
    }

    /** 构造历史存量漂移 BSON：旧版仅含 {@code user_id} 而缺失 {@code customId} 的 {@code WebHookInfo} 文档（覆盖 TAP-13382 / TM-20.2）。 */
    public static Document legacyWebhookDocWithoutCustomId(String userId, String hookUrl) {
        return new Document("_id", new ObjectId())
                .append("user_id", userId)
                .append("url", hookUrl)
                .append("name", "legacy-hook")
                .append("status", "closed")
                .append("createTime", new Date())
                .append("last_updated", new Date());
    }

    /** 构造历史存量漂移 BSON：旧版含 {@code {user}/{parameter1}} 占位符的 {@code UserLogs} 文档（覆盖 TAP-13350 / TM-16.2）。 */
    public static Document legacyUserLogDocWithPlaceholders(String userId, String customId, String username) {
        return new Document("_id", new ObjectId())
                .append("user_id", userId)
                .append("customId", customId)
                .append("username", username)
                .append("modular", "task")
                .append("operation", "start")
                .append("parameter1", "legacy-task-A")
                .append("desc", "{user} started task {parameter1}")
                .append("createTime", new Date())
                .append("last_updated", new Date());
    }

    private static <T extends Node<?>> T named(T node, String id) {
        node.setId(id);
        node.setName(id);
        return node;
    }

    private static DAG chainToDag(List<Node> nodes) {
        List<Edge> edges = new ArrayList<>();
        for (int i = 0; i < nodes.size() - 1; i++) {
            edges.add(new Edge(nodes.get(i).getId(), nodes.get(i + 1).getId()));
        }
        Dag raw = new Dag();
        raw.setNodes(nodes);
        raw.setEdges(edges);
        return DAG.build(raw);
    }
}
