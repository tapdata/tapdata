package com.tapdata.tm.messagequeue.repository;

import com.mongodb.client.result.DeleteResult;
import com.tapdata.tm.messagequeue.MessageQueue;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.convert.MongoConverter;
import org.springframework.data.mongodb.core.mapping.MongoMappingContext;
import org.springframework.data.mongodb.core.query.Query;

import java.util.Date;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

class MessageQueueRepositoryTest {

    private MongoTemplate mongoTemplate;
    private MessageQueueRepository repository;

    @BeforeEach
    void setUp() {
        mongoTemplate = mock(MongoTemplate.class);
        MongoConverter converter = mock(MongoConverter.class);
        MongoMappingContext mappingContext = new MongoMappingContext();
        when(mongoTemplate.getConverter()).thenReturn(converter);
        doReturn(mappingContext).when(converter).getMappingContext();
        repository = new MessageQueueRepository(mongoTemplate);
    }

    @Test
    void saveNewEntitySetsBothCreateAtAndLastUpdAt() {
        MessageQueue entity = new MessageQueue();
        entity.setType("pipe");
        entity.setReceiver("engine-1");

        repository.save(entity);

        assertNotNull(entity.getCreateAt());
        assertNotNull(entity.getLastUpdAt());
        assertEquals(entity.getCreateAt(), entity.getLastUpdAt());
        verify(mongoTemplate, times(1)).insert(entity, "MessageQueue");
    }

    @Test
    void saveNewEntityPreservesProvidedCreateAtAndBackfillsLastUpdAt() {
        Date preset = new Date(1_765_000_000_000L);
        MessageQueue entity = new MessageQueue();
        entity.setType("v1");
        entity.setReceiver("engine-1");
        entity.setCreateAt(preset);

        repository.save(entity);

        assertEquals(preset, entity.getCreateAt());
        assertEquals(preset, entity.getLastUpdAt());
        verify(mongoTemplate, times(1)).insert(entity, "MessageQueue");
    }

    @Test
    void claimMessageReturnsTrueOnlyWhenMongoDeletesDocument() {
        ObjectId id = new ObjectId();
        when(mongoTemplate.remove(any(Query.class), eq(MessageQueue.class), eq("MessageQueue")))
                .thenReturn(DeleteResult.acknowledged(1L))
                .thenReturn(DeleteResult.acknowledged(0L));

        assertTrue(repository.claimMessage(id));
        assertFalse(repository.claimMessage(id));
        assertFalse(repository.claimMessage(null));

        ArgumentCaptor<Query> queryCaptor = ArgumentCaptor.forClass(Query.class);
        verify(mongoTemplate, times(2)).remove(queryCaptor.capture(), eq(MessageQueue.class), eq("MessageQueue"));
        assertEquals(id, queryCaptor.getValue().getQueryObject().get("_id"));
    }
}
