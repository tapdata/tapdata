package com.tapdata.tm.metadatainstance.service;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.metadatainstance.repository.MetadataInstancesRepository;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.DataPermissionHelperImpl;
import com.tapdata.tm.permissions.IDataPermissionHelper;
import com.tapdata.tm.utils.MetadataInstancesFilterUtil;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.RequiresMongo;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.parallel.Isolated;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Run with the OSS Maven profile against a dedicated MongoDB instance. */
@Tag("tm-l1")
@RequiresMongo
@EnabledIfSystemProperty(named = "tm.test.implArtifactId", matches = "tm-oss")
@Isolated
@Timeout(30)
class MetadataSourceProjectionOssMongoIT {
    private static final String SOURCE = "source-1";
    private static final List<String> TABLES = List.of("Orders.Special");

    private final UserDetail reader = new UserDetail("reader", "tenant-a", "reader", "unused", List.of());
    private IDataPermissionHelper previousHelper;
    private MongoClient client;
    private MongoTemplate mongo;
    private MetadataInstancesService service;

    @BeforeEach
    void setUp() {
        String uri = MongoTestGate.requireMongoUri();
        String dbName = MongoTestGate.resolveDatabaseName(uri, "tap13120");
        previousHelper = (IDataPermissionHelper) ReflectionTestUtils.getField(DataPermissionHelper.class,
                "iDataPermissionHelper");
        client = MongoClients.create(uri);
        new DataPermissionHelper(new DataPermissionHelperImpl());
        mongo = new MongoTemplate(client, dbName);
        mongo.getCollection("MetadataInstances").deleteMany(new Document());
        mongo.getCollection("MetadataInstances").insertMany(List.of(
                model(SOURCE, "Orders.Special", "tenant-a", "reader", "a.reader"),
                model(SOURCE, "Orders.Special", "tenant-a", "other", "a.other"),
                model(SOURCE, "Orders.Special", "tenant-b", "reader", "b.reader"),
                model(SOURCE, "OrdersXSpecial", "tenant-a", "reader", "a.regex-lookalike"),
                model("other-source", "Orders.Special", "tenant-a", "reader", "a.other-source")));
        service = new MetadataInstancesServiceImpl(new MetadataInstancesRepository(mongo));
    }

    @AfterEach
    void tearDown() {
        try {
            if (mongo != null) {
                mongo.getCollection("MetadataInstances").deleteMany(new Document());
            }
        } finally {
            if (client != null) {
                client.close();
                new DataPermissionHelper(previousHelper);
            }
        }
    }

    @Test
    void ossProjectionReturnsBothOwnersInOneTenantAndMatchesLiteralNames() {
        var exact = service.findSourceSchemaBySourceId(SOURCE, TABLES, reader, "original_name", "qualified_name");
        var insensitive = service.findSourceSchemaBySourceIdIgnoreCase(SOURCE, List.of("orders.special"),
                reader, "original_name", "qualified_name");
        for (var result : List.of(exact, insensitive)) {
            assertProjected(result, List.of("a.other", "a.reader"));
            assertTrue(result.stream().allMatch(model -> "Orders.Special".equals(model.getOriginalName())));
        }
    }

    @Test
    void ossProjectionWithEmptyNamesReturnsAllTablesForTheSourceAndTenant() {
        var exact = service.findSourceSchemaBySourceId(SOURCE, List.of(), reader, "original_name", "qualified_name");
        var insensitive = service.findSourceSchemaBySourceIdIgnoreCase(SOURCE, List.of(), reader,
                "original_name", "qualified_name");
        assertProjected(exact, List.of("a.other", "a.reader", "a.regex-lookalike"));
        assertProjected(insensitive, List.of("a.other", "a.reader", "a.regex-lookalike"));
    }

    @Test
    void ossDefaultQueryKeepsFullFieldsAndStartQueryKeepsThePrimaryKeyFlag() {
        var full = service.findSourceSchemaBySourceId(SOURCE, List.of(), reader);
        assertEquals(List.of("a.other", "a.reader", "a.regex-lookalike"), qualifiedNames(full));
        for (var row : full) {
            assertEquals("order_id", row.getFields().get(0).getFieldName());
            assertTrue(row.getFields().get(0).getPrimaryKey());
        }
        var selection = service.findSourceSchemasForStart(SOURCE, TABLES, reader);
        assertEquals(2, selection.size());
        for (var row : selection) {
            assertEquals("Orders.Special", row.getOriginalName());
            assertTrue(row.getFields().get(0).getPrimaryKey());
            assertNull(row.getFields().get(0).getFieldName());
        }
    }

    @Test
    void ossStartupProjectionPreservesExpressionSelectionAndCounts() {
        String connection = "startup-selection";
        mongo.getCollection("MetadataInstances").insertMany(List.of(
                startupModel(connection, "primary_key", true),
                startupModel(connection, "unique_index", false)
                        .append("indices", List.of(new Document("indexName", "order_id_unique").append("unique", true))),
                startupModel(connection, "keyless", false),
                startupModel(connection, "order_view", false).append("meta_type", "view"),
                startupModel(connection, "partition_master", true).append("name", "master-id")
                        .append("partitionInfo", new Document("partitionFields", List.of()))
                        .append("partitionMasterTableId", "master-id"),
                startupModel(connection, "partition_child", true).append("name", "child-id")
                        .append("partitionInfo", new Document("partitionFields", List.of()))
                        .append("partitionMasterTableId", "master-id")));

        var full = service.findSourceSchemaBySourceId(connection, null, reader);
        var projected = service.findSourceSchemasForStart(connection, null, reader);

        assertStartupSelection(full, projected, "HasKeys", null,
                List.of("partition_child", "partition_master", "primary_key", "unique_index"));
        assertStartupSelection(full, projected, "OnlyUniqueIndex", null, List.of("unique_index"));
        assertStartupSelection(full, projected, "View", null,
                List.of("keyless", "partition_child", "partition_master", "primary_key", "unique_index"));
        assertStartupSelection(full, projected, "All", true,
                List.of("keyless", "order_view", "partition_master", "primary_key", "unique_index"));
        assertStartupSelection(full, projected, "All", false,
                List.of("keyless", "order_view", "partition_child", "primary_key", "unique_index"));
    }

    private static Document startupModel(String connection, String name, boolean primaryKey) {
        return model(connection, name, "tenant-a", "reader", "startup." + name)
                .append("fields", List.of(new Document("field_name", "order_id").append("primaryKey", primaryKey)));
    }

    private static void assertStartupSelection(List<MetadataInstancesDto> full, List<MetadataInstancesDto> projected,
                                               String mode, Boolean parentOnly, List<String> expected) {
        DatabaseNode node = new DatabaseNode();
        node.setMigrateTableSelectType("expression");
        node.setTableExpression(".*");
        node.setNoPrimaryKeyTableSelectType(mode);
        node.setSyncSourcePartitionTableEnable(parentOnly);

        String scenario = mode + " / syncSourcePartitionTableEnable=" + parentOnly;
        var fullSelection = MetadataInstancesFilterUtil.getSelectedOriginalNames(full, node).stream().sorted().toList();
        var projectedSelection = MetadataInstancesFilterUtil.getSelectedOriginalNames(projected, node).stream().sorted().toList();
        assertEquals(expected, fullSelection, scenario + " full names");
        assertEquals(fullSelection, projectedSelection, scenario + " projected names");
        long fullCount = MetadataInstancesFilterUtil.countFilteredOriginalNames(full, node);
        assertEquals((long) expected.size(), fullCount, scenario + " full count");
        assertEquals(fullCount, MetadataInstancesFilterUtil.countFilteredOriginalNames(projected, node),
                scenario + " projected count");
    }

    private static void assertProjected(List<MetadataInstancesDto> rows, List<String> expectedNames) {
        assertEquals(expectedNames, qualifiedNames(rows));
        rows.forEach(row -> assertNull(row.getFields()));
    }

    private static List<String> qualifiedNames(List<MetadataInstancesDto> rows) {
        return rows.stream().map(MetadataInstancesDto::getQualifiedName).sorted().toList();
    }

    private static Document model(String connection, String name, String tenant, String user, String qualified) {
        return new Document("original_name", name).append("name", name).append("qualified_name", qualified)
                .append("meta_type", "table").append("is_deleted", false).append("sourceType", "SOURCE")
                .append("source", new Document("_id", connection)).append("customId", tenant).append("user_id", user)
                .append("fields", List.of(new Document("field_name", "order_id").append("primaryKey", true)));
    }
}
