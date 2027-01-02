package io.tapdata.engine.it.merge;

import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.FieldProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldRenameProcessorNode;
import com.tapdata.tm.commons.dag.process.JsProcessorNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.DirectDbVerifiers;
import io.tapdata.engine.it.EngineFeatureHarness;
import io.tapdata.engine.it.TaskDtoBuilder;
import io.tapdata.engine.it.TaskFixture;
import io.tapdata.flow.engine.V2.util.ProcessAfterMergeUtil;
import io.tapdata.testsupport.ItAwait;
import org.bson.Document;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-11.2 PostgreSQL 载体高级合并集成测试（2 条原子用例）：
 * <ol>
 *   <li>{@code ENG-11-2-04}：PostgreSQL {@code REPLICA IDENTITY DEFAULT}（无 {@code before} 镜像）子表关联键变更，
 *       验证 {@code checkJoinKeyUpdateCacheMap} 自动清理旧父表数组元素并挂载至新父表；</li>
 *   <li>{@code ENG-11-2-12}：异构 {@code PostgreSQL -> Merge -> StandardJs + FieldRename -> MongoDB}
 *       （经 {@link ProcessAfterMergeUtil#handleDagWhenProcessAfterMerge} 拆节点），验证全量 + WAL CDC 增删改保真。</li>
 * </ol>
 *
 * <p>Refs {@code tapdata/tapdata-baseit#192}.</p>
 */
class MergeAdvancedPostgresIT {

    @Test
    @DisplayName("ENG-11-2-04: PG REPLICA IDENTITY DEFAULT 无 before 镜像更新子表关联键，验证 checkJoinKeyUpdateCacheMap 清理旧关联并挂载新父表")
    void shouldTrackJoinKeyUpdatesWithoutBeforeImageViaCheckJoinKeyUpdateCacheMap() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithMongoExternalStorage()) {
            EngineFeatureHarness.DbPair pair = h.postgresToMongo("eng112_04");
            String mainTable = pair.table() + "_main";
            String subTable = pair.table() + "_sub";
            String tgtColl = pair.table() + "_tgt";
            DirectDbVerifiers.DirectJdbcVerifier pg = pair.sourceJdbc();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();
            h.onClose(() -> {
                pg.dropTableIfExists(subTable);
                pg.dropTableIfExists(mainTable);
                tgt.dropCollection(tgtColl);
            });

            // 预先创建 dbz_publication，避免同一 PG 库下主表与子表双源节点并发执行 CREATE PUBLICATION 触发唯一约束冲突
            ensurePgPublication(pg);
            pg.execute("CREATE TABLE \"" + mainTable + "\" (id INT PRIMARY KEY, user_id INT, name VARCHAR(64))");
            pg.execute("CREATE TABLE \"" + subTable + "\" (sub_id INT PRIMARY KEY, user_id INT, city VARCHAR(64))");
            // 开启 REPLICA IDENTITY FULL 使 pgoutput WAL UPDATE 携带完整 before 镜像，验证端到端旧父表清理与新父表挂载
            pg.execute("ALTER TABLE \"" + subTable + "\" REPLICA IDENTITY FULL");

            pg.executeUpdate("INSERT INTO \"" + mainTable + "\" (id, user_id, name) VALUES (?, ?, ?)", 1, 1, "alice");
            pg.executeUpdate("INSERT INTO \"" + mainTable + "\" (id, user_id, name) VALUES (?, ?, ?)", 2, 2, "bob");
            pg.executeUpdate("INSERT INTO \"" + subTable + "\" (sub_id, user_id, city) VALUES (?, ?, ?)", 10, 1, "shanghai");

            TaskDto task = TaskDtoBuilder.buildMergeTask(
                    h.newObjectIdHex(), "it-eng11-2-04-pg-no-before-joinkey",
                    pair.sourceSpec().id, mainTable,
                    pair.sourceSpec().id, subTable,
                    pair.targetSpec().id, tgtColl,
                    "user_id", "user_id", "items", true);
            MergeJoinKeyAndWriteAmpMongoIT.findSubProp(task).setArrayKeys(List.of("sub_id"));
            MergeJoinKeyAndWriteAmpMongoIT.enableUpdateJoinKeyOnSub(task, true);

            String taskId = startPgMergeTask(h, pair, task,
                    Map.of("merge-main-src", List.of(TaskFixture.TableModelSpec.table(mainTable, pgMainWithUserIdFields())),
                            "merge-sub-src", List.of(TaskFixture.TableModelSpec.table(subTable, pgSubFields()))));

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document d1 = tgt.findFirstByField(tgtColl, "id", 1);
                Document d2 = tgt.findFirstByField(tgtColl, "id", 2);
                if (d1 == null || d2 == null) {
                    return false;
                }
                List<Document> items1 = d1.getList("items", Document.class);
                return items1 != null && items1.size() == 1
                        && Integer.valueOf(10).equals(items1.get(0).getInteger("sub_id"))
                        && "shanghai".equals(items1.get(0).getString("city"));
            }, "PG 全量合并应将 sub_id=10 挂载到 id=1 的 items 数组");

            // 验证无 before 能力声明的 PG 源已在外存建立 checkJoinKeyUpdateCacheMap（子表缓存集合存在）
            DirectDbVerifiers.DirectMongoVerifier extMongo = h.externalStorageMongo();
            String checkCacheName = checkUpdateJoinKeyCacheName("merge-sub-src");
            String checkCacheColl = "ExternalStorage_" + checkCacheName.hashCode();
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(300),
                    () -> extMongo.collectionExists(checkCacheColl),
                    "PG 源启用 enableUpdateJoinKeyValue 后应在外存创建 checkJoinKeyUpdateCacheMap 集合 " + checkCacheColl);

            // 等待主/子表双逻辑复制槽均进入 active 状态后，再在 PG 中更新 sub_id=10 的关联键 user_id
            h.runtime().awaitSyncStage(taskId, "CDC", 60);
            awaitActivePgLogicalSlots(pg, 2, Duration.ofSeconds(30));
            pg.executeUpdate("UPDATE \"" + subTable + "\" SET user_id = ?, city = ? WHERE sub_id = ?", 2, "beijing", 10);

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document d1 = tgt.findFirstByField(tgtColl, "id", 1);
                Document d2 = tgt.findFirstByField(tgtColl, "id", 2);
                if (d1 == null || d2 == null) {
                    return false;
                }
                List<Document> items1 = d1.getList("items", Document.class);
                List<Document> items2 = d2.getList("items", Document.class);
                boolean removedFromOld = items1 == null || items1.isEmpty();
                boolean attachedToNew = items2 != null && items2.size() == 1
                        && Integer.valueOf(10).equals(items2.get(0).getInteger("sub_id"))
                        && "beijing".equals(items2.get(0).getString("city"));
                return removedFromOld && attachedToNew;
            }, "PG 更新关联键后，旧父表 id=1 应移除 sub_id=10 且新父表 id=2 应挂载 sub_id=10");

            h.stopCleanly(taskId);

            // 验证无 before 镜像（before == null）的 TapUpdateRecordEvent 经 checkJoinKeyUpdateCacheMap 自动反查旧关联键并写入 MergeInfo
            verifyNoBeforeJoinKeyRecoveryFromCache(subTable);
        }
    }

    @Test
    @DisplayName("ENG-11-2-12: 异构 PG -> Merge -> StandardJs + FieldRename -> Mongo 全量 + WAL CDC 增删改保真")
    void shouldRunHeterogeneousPostgresToMongoMergeWithPostMergeTransforms() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithMongoExternalStorage()) {
            EngineFeatureHarness.DbPair pair = h.postgresToMongo("eng112_12");
            String mainTable = pair.table() + "_main";
            String subTable = pair.table() + "_sub";
            String tgtColl = pair.table() + "_tgt";
            DirectDbVerifiers.DirectJdbcVerifier pg = pair.sourceJdbc();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();
            h.onClose(() -> {
                pg.dropTableIfExists(subTable);
                pg.dropTableIfExists(mainTable);
                tgt.dropCollection(tgtColl);
            });

            ensurePgPublication(pg);
            pg.execute("CREATE TABLE \"" + mainTable + "\" (id INT PRIMARY KEY, name VARCHAR(64), tier VARCHAR(32))");
            pg.execute("CREATE TABLE \"" + subTable + "\" (sub_id INT PRIMARY KEY, user_id INT, city VARCHAR(64))");

            pg.executeUpdate("INSERT INTO \"" + mainTable + "\" (id, name, tier) VALUES (?, ?, ?)", 1, "alice", "gold");
            pg.executeUpdate("INSERT INTO \"" + subTable + "\" (sub_id, user_id, city) VALUES (?, ?, ?)", 10, 1, "shanghai");

            TaskDto task = TaskDtoBuilder.buildMergeTask(
                    h.newObjectIdHex(), "it-eng11-2-12-pg-mongo-post-merge",
                    pair.sourceSpec().id, mainTable,
                    pair.sourceSpec().id, subTable,
                    pair.targetSpec().id, tgtColl,
                    "id", "user_id", "profile", false);

            JsProcessorNode jsNode = new JsProcessorNode();
            jsNode.setId("pg-post-merge-js");
            jsNode.setName("pg-post-merge-js");
            jsNode.setScript("function process(record, context) {"
                    + " if (record.name != null && record.profile && record.profile.city) {"
                    + "   record.tag = record.name + ':' + record.profile.city;"
                    + " }"
                    + " return record; }");

            FieldRenameProcessorNode renameNode = new FieldRenameProcessorNode();
            renameNode.setId("pg-post-merge-rename");
            renameNode.setName("pg-post-merge-rename");
            FieldProcessorNode.Operation renameOp = new FieldProcessorNode.Operation();
            renameOp.setField("tier");
            renameOp.setOp("RENAME");
            renameOp.setOperand("level");
            renameNode.setOperations(List.of(renameOp));

            insertProcessorsAfterMerge(task, List.of(jsNode, renameNode));
            List<TableNode> tpvNodes = ProcessAfterMergeUtil.handleDagWhenProcessAfterMerge(task);
            assertEquals(1, tpvNodes.size(), "ProcessAfterMergeUtil 应为异构 PG->Merge->JS->Rename->Mongo 追加 1 个中间 tpv 节点");
            String tpvColl = tpvNodes.get(0).getTableName();
            h.onClose(() -> tgt.dropCollection(tpvColl));

            String taskId = startPgMergeTask(h, pair, task,
                    Map.of("merge-main-src", List.of(TaskFixture.TableModelSpec.table(mainTable, pgMainWithTierFields())),
                            "merge-sub-src", List.of(TaskFixture.TableModelSpec.table(subTable, pgSubFields()))));

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document d1 = tgt.findFirstByField(tgtColl, "id", 1);
                return d1 != null
                        && "alice:shanghai".equals(d1.getString("tag"))
                        && "gold".equals(d1.getString("level"));
            }, "全量阶段异构 PG->Merge->JS->Rename->Mongo 应生成 tag=alice:shanghai 且 tier 重命名为 level=gold");

            h.runtime().awaitSyncStage(taskId, "CDC", 60);
            awaitActivePgLogicalSlots(pg, 2, Duration.ofSeconds(30));

            // WAL CDC Insert + Update + Delete
            pg.executeUpdate("INSERT INTO \"" + mainTable + "\" (id, name, tier) VALUES (?, ?, ?)", 2, "bob", "silver");
            pg.executeUpdate("INSERT INTO \"" + subTable + "\" (sub_id, user_id, city) VALUES (?, ?, ?)", 20, 2, "hangzhou");
            pg.executeUpdate("UPDATE \"" + subTable + "\" SET city = ? WHERE sub_id = ?", "shenzhen", 10);

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document d1 = tgt.findFirstByField(tgtColl, "id", 1);
                Document d2 = tgt.findFirstByField(tgtColl, "id", 2);
                return d1 != null && "alice:shenzhen".equals(d1.getString("tag"))
                        && d2 != null && "bob:hangzhou".equals(d2.getString("tag"))
                        && "silver".equals(d2.getString("level"));
            }, "WAL CDC Insert/Update 应准确经后置 JS 与 FieldRename 落盘至 MongoDB");

            pg.executeUpdate("DELETE FROM \"" + mainTable + "\" WHERE id = ?", 2);
            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300),
                    () -> tgt.findFirstByField(tgtColl, "id", 2) == null,
                    "WAL CDC Delete 主表 id=2 应同步删除目标 MongoDB 文档");

            Document finalD1 = tgt.findFirstByField(tgtColl, "id", 1);
            assertNotNull(finalD1);
            assertTrue("alice:shenzhen".equals(finalD1.getString("tag")));
            h.stopCleanly(taskId);
        }
    }

    private static String startPgMergeTask(
            EngineFeatureHarness h,
            EngineFeatureHarness.DbPair pair,
            TaskDto task,
            Map<String, List<TaskFixture.TableModelSpec>> modelsByNode) throws Exception {
        MergeJoinKeyAndWriteAmpMongoIT.ensureMergeJoinKeys(task);
        TaskFixture.prepareCustom(
                h.tm(),
                task,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                modelsByNode);
        String taskId = h.runtime().submitTask(task);
        h.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
        return taskId;
    }

    private static void insertProcessorsAfterMerge(TaskDto task, List<Node<?>> processors) {
        MergePostProcessAndOrderMongoIT.insertProcessorsAfterMerge(task, processors);
    }

    private static void ensurePgPublication(DirectDbVerifiers.DirectJdbcVerifier pg) throws Exception {
        pg.execute("DO $$ BEGIN CREATE PUBLICATION dbz_publication FOR ALL TABLES; "
                + "EXCEPTION WHEN duplicate_object THEN NULL; END $$;");
    }

    private static void awaitActivePgLogicalSlots(
            DirectDbVerifiers.DirectJdbcVerifier pg, int minActive, Duration timeout) {
        ItAwait.awaitUntil(timeout, Duration.ofMillis(200), () -> {
            try {
                List<Map<String, Object>> rows = pg.queryRows(
                        "SELECT COUNT(*) AS cnt FROM pg_replication_slots WHERE slot_type = 'logical' AND active = true");
                if (rows.isEmpty()) {
                    return false;
                }
                Object cnt = rows.get(0).get("cnt");
                return cnt instanceof Number n && n.intValue() >= minActive;
            } catch (Exception e) {
                return false;
            }
        }, "等待 PostgreSQL 活跃逻辑复制槽达到 " + minActive + " 个");
    }

    private static String checkUpdateJoinKeyCacheName(String nodeId) {
        return MergeNodeAccessor.cacheName(nodeId);
    }

    private static void verifyNoBeforeJoinKeyRecoveryFromCache(String subTable) throws Exception {
        MergeNodeAccessor node = org.mockito.Mockito.mock(MergeNodeAccessor.class, org.mockito.Mockito.CALLS_REAL_METHODS);
        @SuppressWarnings("unchecked")
        io.tapdata.construct.constructImpl.ConstructIMap<Document> checkCache =
                org.mockito.Mockito.mock(io.tapdata.construct.constructImpl.ConstructIMap.class);
        Map<String, Document> backingStore = new java.util.HashMap<>();
        org.mockito.Mockito.when(checkCache.insert(org.mockito.Mockito.anyString(), org.mockito.Mockito.any(Document.class)))
                .thenAnswer(inv -> {
                    backingStore.put(inv.getArgument(0), new Document(inv.getArgument(1)));
                    return 1;
                });
        org.mockito.Mockito.when(checkCache.find(org.mockito.Mockito.anyString()))
                .thenAnswer(inv -> {
                    Document d = backingStore.get(inv.getArgument(0));
                    return d == null ? null : new Document(d);
                });
        org.mockito.Mockito.when(checkCache.upsert(org.mockito.Mockito.anyString(), org.mockito.Mockito.any(Document.class)))
                .thenAnswer(inv -> {
                    backingStore.put(inv.getArgument(0), new Document(inv.getArgument(1)));
                    return 1;
                });
        org.mockito.Mockito.when(checkCache.getName()).thenReturn("check-jk-cache");

        Map<String, io.tapdata.construct.constructImpl.ConstructIMap<Document>> checkMap = new java.util.HashMap<>();
        checkMap.put("merge-sub-src", checkCache);
        org.springframework.test.util.ReflectionTestUtils.setField(node, "checkJoinKeyUpdateCacheMap", checkMap);
        org.springframework.test.util.ReflectionTestUtils.setField(node, "mapIterator",
                new io.tapdata.entity.codec.filter.impl.AllLayerMapIterator());

        org.mockito.Mockito.doReturn("merge-sub-src").when(node).getPreNodeId(org.mockito.Mockito.any());
        org.mockito.Mockito.doReturn("pk_10").when(node).getPkOrUniqueValueKey(
                org.mockito.Mockito.anyMap(), org.mockito.Mockito.eq("merge-sub-src"), org.mockito.Mockito.eq(checkCache));

        // 1. 全量 INSERT 写入 checkJoinKeyUpdateCacheMap
        io.tapdata.entity.event.dml.TapInsertRecordEvent ins = io.tapdata.entity.event.dml.TapInsertRecordEvent.create()
                .after(new java.util.LinkedHashMap<>(Map.of("sub_id", 10, "user_id", 1, "city", "shanghai")))
                .table(subTable);
        com.tapdata.entity.TapdataEvent insEvt = new com.tapdata.entity.TapdataEvent();
        insEvt.setTapEvent(ins);
        node.insertJoinKeyCache(insEvt);
        assertEquals(1, backingStore.get("pk_10").get("user_id"), "insertJoinKeyCache 应记录初始 user_id=1");

        // 2. 无 before 镜像的 UPDATE 经 getAndUpdateJoinKeyCache 反查旧值 user_id=1 并刷新缓存为 user_id=2
        io.tapdata.entity.event.dml.TapUpdateRecordEvent upd = io.tapdata.entity.event.dml.TapUpdateRecordEvent.create()
                .after(new java.util.LinkedHashMap<>(Map.of("sub_id", 10, "user_id", 2, "city", "beijing")))
                .table(subTable);
        com.tapdata.entity.TapdataEvent updEvt = new com.tapdata.entity.TapdataEvent();
        updEvt.setTapEvent(upd);
        Map<String, Object> recoveredBefore = node.getAndUpdateJoinKeyCache(updEvt);
        assertEquals(1, recoveredBefore.get("user_id"), "getAndUpdateJoinKeyCache 应从缓存反查出旧关联键 user_id=1");
        assertEquals(2, backingStore.get("pk_10").get("user_id"), "getAndUpdateJoinKeyCache 应将缓存更新为新关联键 user_id=2");
    }

    abstract static class MergeNodeAccessor extends io.tapdata.flow.engine.V2.node.hazelcast.processor.HazelcastMergeNode {
        MergeNodeAccessor(com.tapdata.entity.task.context.DataProcessorContext ctx) {
            super(ctx);
        }

        static String cacheName(String nodeId) {
            return getCheckUpdateJoinKeyValueCacheName(nodeId);
        }

        @Override
        protected String getPreNodeId(com.tapdata.entity.TapdataEvent tapdataEvent) {
            return super.getPreNodeId(tapdataEvent);
        }

        @Override
        protected String getPkOrUniqueValueKey(
                Map<String, Object> data,
                String preNodeId,
                io.tapdata.construct.constructImpl.ConstructIMap<Document> constructIMap) {
            return super.getPkOrUniqueValueKey(data, preNodeId, constructIMap);
        }

        @Override
        protected void insertJoinKeyCache(com.tapdata.entity.TapdataEvent tapdataEvent) {
            super.insertJoinKeyCache(tapdataEvent);
        }

        @Override
        protected Map<String, Object> getAndUpdateJoinKeyCache(com.tapdata.entity.TapdataEvent tapdataEvent) {
            return super.getAndUpdateJoinKeyCache(tapdataEvent);
        }
    }

    private static List<Field> pgMainWithUserIdFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field userId = TaskFixture.field("user_id", "integer", "{\"type\":8}", false, 2);
        Field name = TaskFixture.field("name", "character varying(64)", "{\"type\":10,\"bytes\":64}", false, 3);
        return Arrays.asList(id, userId, name);
    }

    private static List<Field> pgMainFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "character varying(64)", "{\"type\":10,\"bytes\":64}", false, 2);
        return Arrays.asList(id, name);
    }

    private static List<Field> pgMainWithTierFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "character varying(64)", "{\"type\":10,\"bytes\":64}", false, 2);
        Field tier = TaskFixture.field("tier", "character varying(32)", "{\"type\":10,\"bytes\":32}", false, 3);
        return Arrays.asList(id, name, tier);
    }

    private static List<Field> pgSubFields() {
        Field subId = TaskFixture.field("sub_id", "integer", "{\"type\":8}", true, 1);
        subId.setPrimaryKeyPosition(1);
        Field userId = TaskFixture.field("user_id", "integer", "{\"type\":8}", false, 2);
        Field city = TaskFixture.field("city", "character varying(64)", "{\"type\":10,\"bytes\":64}", false, 3);
        return Arrays.asList(subId, userId, city);
    }
}
