package com.tapdata.tm.task.service;

import com.tapdata.tm.base.dto.Field;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.externalStorage.CacheCollection;
import com.tapdata.tm.commons.externalStorage.ExternalStorageDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.externalStorage.entity.ExternalStorageEntity;
import com.tapdata.tm.externalStorage.repository.ExternalStorageRepository;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class SharedCacheMigrationIT {
    @Test
    void upgradeRollback() {
        var repo = mock(ExternalStorageRepository.class);
        var user = mock(UserDetail.class);
        var binding = new SharedCacheBinding(repo);
        var template = new ExternalStorageEntity();
        template.setId(new ObjectId());
        template.setTable("shared");
        template.setType("mongodb");
        template.setDefaultStorage(true);
        when(repo.findById(eq(template.getId()), any(Field.class))).thenReturn(Optional.of(template));

        CacheNode a = node("A", template);
        CacheNode b = node("B", template);
        assertTrue(binding.bind(a, null, user));
        assertTrue(binding.bind(b, null, user));
        var captured = ArgumentCaptor.forClass(ExternalStorageEntity.class);
        verify(repo, times(2)).insert(captured.capture(), same(user));
        var first = captured.getAllValues().get(0);
        var second = captured.getAllValues().get(1);
        assertNotEquals(first.getTable(), second.getTable());
        assertEquals("shared", template.getTable());
        assertTrue(template.isDefaultStorage());
        assertFalse(first.isDefaultStorage());
        assertEquals("td_cache_" + a.getExternalStorageId(), first.getTable());
        assertEquals("td_cache_" + b.getExternalStorageId(), second.getTable());
        when(repo.findById(eq(first.getId()), any(Field.class))).thenReturn(Optional.of(first));
        CacheNode edited = node("A", template);
        assertFalse(binding.bind(edited, a, user));
        assertEquals(a.getExternalStorageId(), edited.getExternalStorageId());
        assertFalse(binding.bind(edited, a, user));
        assertTrue(binding.bind(node("C", first), null, user));

        when(repo.findOne(any(org.springframework.data.mongodb.core.query.Query.class)))
                .thenReturn(Optional.of(template));
        CacheNode implicit = node("D", template);
        implicit.setExternalStorageId(null);
        assertTrue(binding.bind(implicit, null, user));
        assertNotEquals(template.getId().toHexString(), implicit.getExternalStorageId());

        implicit.setExternalStorageId("default");
        assertTrue(binding.bind(implicit, null, user));
        implicit.setExternalStorageId("invalid");
        assertThrows(com.tapdata.tm.base.exception.BizException.class, () -> binding.bind(implicit, null, user));
        template.setCustomId("tenant-a");
        when(user.getCustomerId()).thenReturn("tenant-b");
        assertThrows(com.tapdata.tm.base.exception.BizException.class, () -> binding.bind(node("E", template), null, user));
        when(user.getCustomerId()).thenReturn("tenant-a");
        assertTrue(binding.bind(node("E", template), null, user));

        var dto = new ExternalStorageDto();
        dto.setType("mongodb");
        dto.setTable("shared");
        assertThrows(IllegalStateException.class, () -> CacheCollection.requireOwner("A", dto));
        dto.setId(first.getId());
        dto.setTable(first.getTable());
        dto.setAttrs(first.getAttrs());
        assertDoesNotThrow(() -> CacheCollection.requireOwner("A", dto));
        assertThrows(IllegalStateException.class, () -> CacheCollection.requireOwner("B", dto));
        dto.setTable(second.getTable());
        assertThrows(IllegalStateException.class, () -> CacheCollection.requireOwner("A", dto));
    }

    private CacheNode node(String id, ExternalStorageEntity source) {
        CacheNode node = new CacheNode();
        node.setId(id);
        node.setExternalStorageId(source.getId().toHexString());
        return node;
    }
}
