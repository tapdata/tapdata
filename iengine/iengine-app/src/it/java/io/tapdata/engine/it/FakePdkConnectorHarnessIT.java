package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.DDLConfiguration;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 零外部数据库 Fake-PDK 底座能力自测（不依赖 DBForge、不依赖外部连接器 shaded jar）。
 *
 * <p>验证完整引擎链路：
 * {@code MockTM 内存合成 JAR 下载 → TapConnectorManager 加载 FakePdkConnector →
 * 全量批次读取 → 进入 CDC → 实时注入 I/U/D 与 ADD COLUMN DDL → 目标内存快照精准收敛}。
 */
@EngineFakePdk
class FakePdkConnectorHarnessIT {

    @Test
    @DisplayName("Fake-PDK 零外库闭环：全量读取 + CDC 实时增删改 + ADD COLUMN DDL 传播")
    void shouldRunFullAndCdcAndDdlWithoutExternalDatabase() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("fakedemo");
            String table = pair.table();

            // 1. 预置 2 条全量种子数据
            pair.source()
                    .seedBatchRow(table, row(1, "alice"))
                    .seedBatchRow(table, row(2, "bob"));

            // 2. 构造开启 DDL 同步的迁移任务（显式传空禁用列表）
            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    h.newObjectIdHex(),
                    "it-fake-pdk-e2e",
                    pair.sourceSpec().id,
                    pair.targetSpec().id,
                    List.of(table));
            TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

            List<Field> fields = TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE);
            String taskId = h.prepareAndStartCdc(pair, task, fields);

            // 3. 验证全量阶段 2 行到达内存目标端
            pair.target().awaitTargetRowCount(table, 2, Duration.ofSeconds(30));
            assertEquals("alice", pair.target().targetRow(table, 1).get("name"));
            assertEquals("bob", pair.target().targetRow(table, 2).get("name"));

            // 4. 实时注入 CDC Insert / Update / Delete
            pair.source()
                    .emitInsert(table, row(3, "charlie"))
                    .emitUpdate(table, row(1, "alice"), row(1, "alice_v2"))
                    .emitDelete(table, row(2, "bob"));

            pair.target().awaitTargetRowValue(table, 1, "name", "alice_v2", Duration.ofSeconds(30));
            pair.target().awaitTargetRowValue(table, 3, "name", "charlie", Duration.ofSeconds(30));
            pair.target().awaitTargetRowCount(table, 2, Duration.ofSeconds(30));
            assertNull(pair.target().targetRow(table, 2), "删除的主键 id=2 不应残留在目标端");

            // 5. 实时注入 ADD COLUMN DDL 并验证目标端收到 TapNewFieldEvent
            TapField extraCol = new TapField("remark", "STRING").tapType(new TapString().bytes(255L)).nullable(true);
            pair.source().emitNewField(table, extraCol);
            pair.target().awaitDdlEvent(TapNewFieldEvent.class, Duration.ofSeconds(30));
            assertEquals(1, pair.target().ddlEventsOf(TapNewFieldEvent.class).size(),
                    "目标端应收到 Fake-PDK 注入的 TapNewFieldEvent");
            assertTrue(pair.target().createdTables().contains(table));

            h.stopCleanly(taskId);
        }
    }

    private static Map<String, Object> row(int id, String name) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        return m;
    }
}
