package com.tapdata.tm.task.repository;

import com.mongodb.client.result.UpdateResult;
import com.tapdata.tm.base.reporitory.BaseRepository;
import com.tapdata.tm.config.security.SimpleGrantedAuthority;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.IDataPermissionHelper;
import com.tapdata.tm.task.entity.TaskEntity;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.convert.MongoConverter;
import org.springframework.data.mongodb.core.mapping.MongoMappingContext;
import org.springframework.data.mongodb.core.query.BasicQuery;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TaskRepositoryOptimisticLockTest {

    private MongoTemplate mongoTemplate;
    private TaskRepository repository;
    private IDataPermissionHelper originalHelper;
    private IDataPermissionHelper mockHelper;
    private UserDetail userDetail;

    @BeforeEach
    void setUp() {
        originalHelper = (IDataPermissionHelper) ReflectionTestUtils.getField(DataPermissionHelper.class, "iDataPermissionHelper");
        mockHelper = mock(IDataPermissionHelper.class);
        new DataPermissionHelper(mockHelper);

        mongoTemplate = mock(MongoTemplate.class);
        MongoConverter converter = mock(MongoConverter.class);
        MongoMappingContext mappingContext = new MongoMappingContext();
        when(mongoTemplate.getConverter()).thenReturn(converter);
        doReturn(mappingContext).when(converter).getMappingContext();
        repository = new TaskRepository(mongoTemplate);

        userDetail = mock(UserDetail.class);
        when(userDetail.getCustomerId()).thenReturn("cust-1");
        when(userDetail.getUserId()).thenReturn("user-1");
        when(userDetail.isRoot()).thenReturn(false);
        when(userDetail.isFreeAuth()).thenReturn(false);
        doReturn(List.of(new SimpleGrantedAuthority("USER"))).when(userDetail).getAuthorities();
    }

    @AfterEach
    void tearDown() {
        ReflectionTestUtils.setField(DataPermissionHelper.class, "iDataPermissionHelper", originalHelper);
    }

    @Test
    @DisplayName("enterprise addOrFilter injects $or (null key) -> buildOptimisticLockQuery wraps in BasicQuery $and without conflict")
    void buildOptimisticLockQueryWithEnterpriseOrFilter() {
        when(mockHelper.setFilterConditions(anyBoolean(), any(Query.class), eq(userDetail))).thenAnswer(inv -> {
            Query q = inv.getArgument(1);
            BaseRepository.addOrFilter(q,
                    Criteria.where("user_id").is("user-1"),
                    Criteria.where("permissions.typeId").is("role-edit"));
            return true;
        });

        ObjectId taskId = new ObjectId();
        Query casQuery = assertDoesNotThrow(() ->
                repository.buildOptimisticLockQuery(taskId, userDetail, "1001"));

        assertInstanceOf(BasicQuery.class, casQuery);
        Document root = casQuery.getQueryObject();
        assertTrue(root.containsKey("$and"));
        assertFalse(root.containsKey("$or"));

        @SuppressWarnings("unchecked")
        List<Document> andList = root.get("$and", List.class);
        assertEquals(2, andList.size());

        Document baseDoc = andList.get(0);
        assertEquals(taskId, baseDoc.get("_id"));
        assertEquals("cust-1", baseDoc.get("customId"));
        assertTrue(baseDoc.containsKey("$or"));

        Document casDoc = andList.get(1);
        assertEquals(new Document("editVersion", "1001"), casDoc);
    }

    @Test
    @DisplayName("enterprise double addOrFilter injects $and -> buildOptimisticLockQuery wraps cleanly in BasicQuery $and")
    void buildOptimisticLockQueryWithExistingAndFilter() {
        when(mockHelper.setFilterConditions(anyBoolean(), any(Query.class), eq(userDetail))).thenAnswer(inv -> {
            Query q = inv.getArgument(1);
            BaseRepository.addOrFilter(q,
                    Criteria.where("user_id").is("user-1"),
                    Criteria.where("permissions.typeId").is("role-edit"));
            BaseRepository.addOrFilter(q,
                    Criteria.where("is_deleted").is(false),
                    Criteria.where("is_deleted").exists(false));
            return true;
        });

        ObjectId taskId = new ObjectId();
        Query casQuery = assertDoesNotThrow(() ->
                repository.buildOptimisticLockQuery(taskId, userDetail, "1002"));

        assertInstanceOf(BasicQuery.class, casQuery);
        Document root = casQuery.getQueryObject();
        assertTrue(root.containsKey("$and"));

        @SuppressWarnings("unchecked")
        List<Document> andList = root.get("$and", List.class);
        assertEquals(2, andList.size());
        Document baseDoc = andList.get(0);
        assertEquals(taskId, baseDoc.get("_id"));
        assertEquals("cust-1", baseDoc.get("customId"));
        assertTrue(baseDoc.containsKey("$or") || baseDoc.containsKey("$and"));

        assertEquals(new Document("editVersion", "1002"), andList.get(1));
    }

    @Test
    @DisplayName("standard query without $or/$and adds strict editVersion CAS criteria without pageVersion bypass")
    void buildOptimisticLockQueryWithoutOrOrAndFilter() {
        when(mockHelper.setFilterConditions(anyBoolean(), any(Query.class), eq(userDetail))).thenReturn(false);

        ObjectId taskId = new ObjectId();
        Query casQuery = assertDoesNotThrow(() ->
                repository.buildOptimisticLockQuery(taskId, userDetail, "1003"));

        Document root = casQuery.getQueryObject();
        assertFalse(root.containsKey("$and"));
        assertFalse(root.containsKey("$or"));
        assertEquals(taskId, root.get("_id"));
        assertEquals("cust-1", root.get("customId"));
        assertEquals("user-1", root.get("user_id"));
        assertEquals("1003", root.get("editVersion"));
        assertFalse(root.containsKey("pageVersion"));
    }

    @Test
    @DisplayName("null expectedEditVersion matches null or missing editVersion and wraps safely under enterprise $or filter")
    void buildOptimisticLockQueryWithNullExpectedEditVersion() {
        when(mockHelper.setFilterConditions(anyBoolean(), any(Query.class), eq(userDetail))).thenReturn(false);
        ObjectId taskId = new ObjectId();
        Query standardQuery = repository.buildOptimisticLockQuery(taskId, userDetail, null);
        Document standardDoc = standardQuery.getQueryObject();
        assertNullEditVersionOrDocument(standardDoc);

        when(mockHelper.setFilterConditions(anyBoolean(), any(Query.class), eq(userDetail))).thenAnswer(inv -> {
            Query q = inv.getArgument(1);
            BaseRepository.addOrFilter(q,
                    Criteria.where("user_id").is("user-1"),
                    Criteria.where("permissions.typeId").is("role-edit"));
            return true;
        });
        Query enterpriseQuery = assertDoesNotThrow(() ->
                repository.buildOptimisticLockQuery(taskId, userDetail, null));
        assertInstanceOf(BasicQuery.class, enterpriseQuery);
        @SuppressWarnings("unchecked")
        List<Document> andList = enterpriseQuery.getQueryObject().get("$and", List.class);
        assertEquals(2, andList.size());
        assertNullEditVersionOrDocument(andList.get(1));
    }

    @Test
    @DisplayName("saveWithOptimisticLock returns null on 0 match and reloads by id on 1 match under enterprise $or filter")
    void saveWithOptimisticLockEndToEndUnderEnterpriseFilter() {
        when(mockHelper.setFilterConditions(anyBoolean(), any(Query.class), eq(userDetail))).thenAnswer(inv -> {
            Query q = inv.getArgument(1);
            BaseRepository.addOrFilter(q,
                    Criteria.where("user_id").is("user-1"),
                    Criteria.where("permissions.typeId").is("role-edit"));
            return true;
        });

        ObjectId taskId = new ObjectId();
        TaskEntity entity = new TaskEntity();
        entity.setId(taskId);
        entity.setEditVersion("1002");
        entity.setPageVersion("page-A");

        when(mongoTemplate.updateFirst(any(Query.class), any(Update.class), eq(TaskEntity.class)))
                .thenReturn(UpdateResult.acknowledged(0L, 0L, null))
                .thenReturn(UpdateResult.acknowledged(1L, 1L, null));
        TaskEntity persisted = new TaskEntity();
        persisted.setId(taskId);
        persisted.setEditVersion("1002");
        when(mongoTemplate.findOne(any(Query.class), eq(TaskEntity.class), any())).thenReturn(persisted);

        assertNull(repository.saveWithOptimisticLock(entity, userDetail, "1001"));
        TaskEntity result = repository.saveWithOptimisticLock(entity, userDetail, "1001");
        assertSame(persisted, result);

        ArgumentCaptor<Query> queryCaptor = ArgumentCaptor.forClass(Query.class);
        verify(mongoTemplate, org.mockito.Mockito.times(2))
                .updateFirst(queryCaptor.capture(), any(Update.class), eq(TaskEntity.class));
        for (Query captured : queryCaptor.getAllValues()) {
            assertInstanceOf(BasicQuery.class, captured);
            assertTrue(captured.getQueryObject().containsKey("$and"));
        }
    }

    private static void assertNullEditVersionOrDocument(Document doc) {
        assertTrue(doc.containsKey("$or"));
        @SuppressWarnings("unchecked")
        List<Document> orList = doc.get("$or", List.class);
        assertNotNull(orList);
        assertEquals(2, orList.size());
        assertEquals(new Document("editVersion", null), orList.get(0));
        assertEquals(new Document("editVersion", new Document("$exists", false)), orList.get(1));
    }
}
