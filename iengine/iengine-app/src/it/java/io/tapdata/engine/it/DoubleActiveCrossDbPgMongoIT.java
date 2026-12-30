package io.tapdata.engine.it;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@RequiresDbForge
@RequiresMongo
@RequiresConnector({"postgres", "mongodb"})
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-07.6 异构 PG↔MongoDB 双向防循环互写与心跳集合隔离（PostgreSQL + MongoDB 真库）")
class DoubleActiveCrossDbPgMongoIT {

    private static EngineFeatureHarness harness;

    @BeforeAll
    static void setUpHarness() throws Exception {
        harness = EngineFeatureHarness.open();
    }

    @AfterAll
    static void tearDownHarness() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    @DisplayName("ENG-04-20 双向防循环同步：异构 PG↔MongoDB 互传零循环放大")
    void eng04_20_heterogeneousPgMongoBidirectionalConvergesZeroLoop() throws Exception {
        runBidirectionalPgMongoScenario("da_het20", false);
    }

    @Test
    @DisplayName("ENG-07.6-05 异构 PG↔MongoDB 双向防循环互写与心跳集合隔离验证")
    void eng07_6_05_pgMongoDoubleActiveAndMarkerIsolation() throws Exception {
        runBidirectionalPgMongoScenario("da_het05", true);
    }

    private void runBidirectionalPgMongoScenario(String prefix, boolean markerIsolationFocus) throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToMongo(prefix);
        String table = pair.table();
        String pgUrl = Stage6DEoSupport.pgJdbcUrl(pair.sourceSpec());
        String pgUser = Stage6DEoSupport.pgUser(pair.sourceSpec());
        String pgPwd = Stage6DEoSupport.pgPassword(pair.sourceSpec());
        String mongoUri = String.valueOf(pair.targetSpec().config.get("uri"));
        String mongoDbName = String.valueOf(pair.targetSpec().config.get("database"));
        Map<String, Object> mongoCfg = new java.util.LinkedHashMap<>(pair.targetSpec().config);
        mongoCfg.put("enableFillingModifiedData", true);
        TaskFixture.ConnSpec mongoSpec = new TaskFixture.ConnSpec()
                .id(pair.targetSpec().id)
                .name(pair.targetSpec().name)
                .connectionType(pair.targetSpec().connectionType)
                .databaseType(pair.targetSpec().databaseType)
                .pdkHash(pair.targetSpec().pdkHash)
                .pdkType(pair.targetSpec().pdkType)
                .config(mongoCfg);

        String taskPg2Mongo = harness.newObjectIdHex();
        String taskMongo2Pg = harness.newObjectIdHex();
        String pgSrcNode = "da-pg-src-" + taskPg2Mongo.substring(16);
        String mongoTgtNode = "da-mg-tgt-" + taskPg2Mongo.substring(16);
        String mongoSrcNode = "da-mg-src-" + taskMongo2Pg.substring(16);
        String pgTgtNode = "da-pg-tgt-" + taskMongo2Pg.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), table, Stage6DEoSupport.DOUBLE_ACTIVE_TABLE));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskPg2Mongo, pgUrl, pgUser, pgPwd));
        cleanup.register(() -> harness.stopIfRunning(taskPg2Mongo));
        cleanup.register(() -> harness.stopIfRunning(taskMongo2Pg));
        cleanup.register(() -> pair.targetMongo().dropCollection(table));
        cleanup.register(() -> pair.targetMongo().dropCollection(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE));

        Throwable primary = null;
        try (MongoClient mongoClient = MongoClients.create(mongoUri)) {
            MongoDatabase mongoDb = mongoClient.getDatabase(mongoDbName);

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (\"_id\" INT PRIMARY KEY, name VARCHAR(128))");
            mongoDb.createCollection(table);

            TaskDto pg2mg = Stage6DEoSupport.stampTaskForMetrics(TaskDtoBuilder.buildDoubleActiveTask(
                    taskPg2Mongo, "it-pg2mg-" + prefix, pair.sourceSpec().id, mongoSpec.id, List.of(table)));
            Stage6DEoSupport.isolateNodes(pg2mg, pgSrcNode, mongoTgtNode);
            TaskFixture.prepareCustom(harness.runtime(), pg2mg, List.of(pair.sourceSpec(), mongoSpec),
                    Map.of(pgSrcNode, List.of(TaskFixture.TableModelSpec.table(table, pgIntOidFields()))));
            harness.trackTask(taskPg2Mongo);
            harness.runtime().submitTask(pg2mg);
            harness.runtime().awaitTaskStatus(taskPg2Mongo, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskPg2Mongo, "CDC", 90);

            TaskDto mg2pg = Stage6DEoSupport.stampTaskForMetrics(TaskDtoBuilder.buildDoubleActiveTask(
                    taskMongo2Pg, "it-mg2pg-" + prefix, mongoSpec.id, pair.sourceSpec().id, List.of(table)));
            Stage6DEoSupport.isolateNodes(mg2pg, mongoSrcNode, pgTgtNode);
            TaskFixture.prepareCustom(harness.runtime(), mg2pg, List.of(pair.sourceSpec(), mongoSpec),
                    Map.of(mongoSrcNode, List.of(TaskFixture.TableModelSpec.table(table, mongoIntIdFields()))));
            harness.trackTask(taskMongo2Pg);
            harness.runtime().submitTask(mg2pg);
            harness.runtime().awaitTaskStatus(taskMongo2Pg, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskMongo2Pg, "CDC", 90);

            if (markerIsolationFocus) {
                // ENG-07.6-05: 双向并发 I/U/D + 心跳表/集合结构隔离验证
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (\"_id\", name) VALUES (?, ?)", 1, "from_pg");
                mongoDb.getCollection(table).insertOne(new Document("_id", 2).append("name", "from_mongo"));
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (\"_id\", name) VALUES (?, ?)", 3, "pg_del_me");
                mongoDb.getCollection(table).insertOne(new Document("_id", 4).append("name", "mg_del_me"));

                ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                        () -> pair.targetMongo().findFirstByField(table, "_id", 1) != null
                                && pair.targetMongo().findFirstByField(table, "_id", 3) != null,
                        "PG insert 必须同步到 Mongo");
                EngineFeatureHarness.awaitRowEquals(pair.sourceJdbc(), table, "_id", 2, Map.of("name", "from_mongo"), Duration.ofSeconds(45));
                EngineFeatureHarness.awaitRowEquals(pair.sourceJdbc(), table, "_id", 4, Map.of("name", "mg_del_me"), Duration.ofSeconds(45));

                pair.sourceJdbc().executeUpdate("UPDATE \"" + table + "\" SET name = 'from_pg_v2' WHERE \"_id\" = 1");
                mongoDb.getCollection(table).updateOne(new Document("_id", 2), new Document("$set", new Document("name", "from_mongo_v2")));
                pair.sourceJdbc().executeUpdate("DELETE FROM \"" + table + "\" WHERE \"_id\" = 3");
                mongoDb.getCollection(table).deleteOne(new Document("_id", 4));

                ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                    Document d1 = pair.targetMongo().findFirstByField(table, "_id", 1);
                    Document d3 = pair.targetMongo().findFirstByField(table, "_id", 3);
                    return d1 != null && "from_pg_v2".equals(d1.getString("name")) && d3 == null;
                }, "PG update/delete 必须收敛到 Mongo");
                EngineFeatureHarness.awaitRowEquals(pair.sourceJdbc(), table, "_id", 2, Map.of("name", "from_mongo_v2"), Duration.ofSeconds(45));
                ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                    try {
                        return pair.sourceJdbc().queryRowByPk(table, "_id", 4) == null
                                && pair.sourceJdbc().count(table) == 2L
                                && pair.targetMongo().count(table) == 2L;
                    } catch (SQLException e) {
                        return false;
                    }
                }, "Mongo delete 必须收敛到 PG 且双端均剩 2 行");

                assertTrue(pair.sourceJdbc().tableExists(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE), "PG 端必须存在 _tap_double_active");
                Document mongoMarker = mongoDb.getCollection(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE)
                        .find(new Document("_id", "aaaaaaaa")).first();
                assertNotNull(mongoMarker, "Mongo 端必须存在 _tap_double_active(_id='aaaaaaaa')");
                assertEquals(1L, pair.sourceJdbc().count(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE));
                assertEquals(1L, mongoDb.getCollection(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE).countDocuments());
                assertEquals(null, mongoMarker.get("c1"), "PG 心跳列 c1 不得串同步到 Mongo 心跳集合");
                assertEquals(null, mongoMarker.get("c2"), "PG 心跳列 c2 不得串同步到 Mongo 心跳集合");
                Map<String, String> pgMarkerCols = pair.sourceJdbc().columnTypes(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE);
                assertTrue(!pgMarkerCols.containsKey("ts"), "Mongo 心跳字段 ts 不得串同步到 PG 心跳表");
            } else {
                // ENG-04-20: 多轮连续批写 I/U/D 互传与零循环写放大收敛
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (\"_id\", name) VALUES (10, 'p10'), (11, 'p11'), (12, 'p12')");
                mongoDb.getCollection(table).insertMany(List.of(
                        new Document("_id", 20).append("name", "m20"),
                        new Document("_id", 21).append("name", "m21"),
                        new Document("_id", 22).append("name", "m22")));
                ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                    try {
                        return pair.sourceJdbc().count(table) == 6L && pair.targetMongo().count(table) == 6L;
                    } catch (SQLException e) {
                        return false;
                    }
                }, "双端批写插入必须收敛至 6 行");

                pair.sourceJdbc().executeUpdate("UPDATE \"" + table + "\" SET name = 'p10_v2' WHERE \"_id\" = 10");
                pair.sourceJdbc().executeUpdate("UPDATE \"" + table + "\" SET name = 'p10_v3' WHERE \"_id\" = 10");
                mongoDb.getCollection(table).updateOne(new Document("_id", 20), new Document("$set", new Document("name", "m20_v2")));
                pair.sourceJdbc().executeUpdate("DELETE FROM \"" + table + "\" WHERE \"_id\" IN (11, 12)");
                mongoDb.getCollection(table).deleteMany(new Document("_id", new Document("$in", List.of(21, 22))));

                ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                    try {
                        Document m10 = pair.targetMongo().findFirstByField(table, "_id", 10);
                        Map<String, Object> p20 = pair.sourceJdbc().queryRowByPk(table, "_id", 20);
                        return pair.sourceJdbc().count(table) == 2L
                                && pair.targetMongo().count(table) == 2L
                                && m10 != null && "p10_v3".equals(m10.getString("name"))
                                && p20 != null && "m20_v2".equals(String.valueOf(p20.get("name")));
                    } catch (SQLException e) {
                        return false;
                    }
                }, "多轮批写 I/U/D 后双端必须精确收敛至 2 行");
            }

            List<Map<String, Object>> pgMarkerRows = Stage6DEoSupport.queryPgRows(
                    pgUrl, pgUser, pgPwd, Stage6DEoSupport.DOUBLE_ACTIVE_TABLE, "c1");
            String pgC2 = pgMarkerRows.isEmpty() ? null : String.valueOf(pgMarkerRows.get(0).get("c2"));
            Document mgMarkerDoc = mongoDb.getCollection(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE)
                    .find(new Document("_id", "aaaaaaaa")).first();
            Long mgTs = mgMarkerDoc != null ? mgMarkerDoc.getLong("ts") : null;

            ItAssertions.assertRemainsTrue(Duration.ofSeconds(3), Duration.ofMillis(300), () -> {
                try {
                    List<Map<String, Object>> curPgRows = Stage6DEoSupport.queryPgRows(
                            pgUrl, pgUser, pgPwd, Stage6DEoSupport.DOUBLE_ACTIVE_TABLE, "c1");
                    String curPgC2 = curPgRows.isEmpty() ? null : String.valueOf(curPgRows.get(0).get("c2"));
                    Document curMg = mongoDb.getCollection(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE)
                            .find(new Document("_id", "aaaaaaaa")).first();
                    Long curMgTs = curMg != null ? curMg.getLong("ts") : null;
                    return pair.sourceJdbc().count(table) == 2L
                            && pair.targetMongo().count(table) == 2L
                            && String.valueOf(pgC2).equals(String.valueOf(curPgC2))
                            && String.valueOf(mgTs).equals(String.valueOf(curMgTs));
                } catch (SQLException e) {
                    return false;
                }
            }, "异构 PG↔Mongo 双活收敛后不得持续震荡或回弹放大");

            harness.stopCleanly(taskPg2Mongo);
            harness.stopCleanly(taskMongo2Pg);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    private static List<Field> pgIntOidFields() {
        Field id = TaskFixture.field("_id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "character varying(128)", "{\"type\":10,\"bytes\":128}", false, 2);
        return Arrays.asList(id, name);
    }

    private static List<Field> mongoIntIdFields() {
        Field id = TaskFixture.field("_id", "INT32", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":256}", false, 2);
        return Arrays.asList(id, name);
    }
}
