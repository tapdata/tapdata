package com.tapdata.tm.ds.repository;

import com.tapdata.tm.ds.entity.DataSourceEntity;
import com.tapdata.tm.ds.utils.DSConfigUtil;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;

class DataSourceRepositoryTest {
    @Test
    void encryptionFailureDoesNotExposeConfigOrTheExceptionMessage() {
        DataSourceRepository repository = mock(DataSourceRepository.class);
        DataSourceEntity entity = new DataSourceEntity();
        entity.setId(new ObjectId());
        entity.setConfig(Map.of("sslKey", "synthetic-config-value"));
        doCallRealMethod().when(repository).encryptConfig(entity);

        try (MockedStatic<DSConfigUtil> crypto = mockStatic(DSConfigUtil.class)) {
            crypto.when(() -> DSConfigUtil.encrypt(anyString()))
                    .thenThrow(new IllegalArgumentException("synthetic-encryption-detail"));

            RuntimeException error = assertThrows(RuntimeException.class, () -> repository.encryptConfig(entity));

            assertTrue(error.getMessage().contains(entity.getId().toHexString()));
            assertTrue(error.getMessage().contains("IllegalArgumentException"));
            assertFalse(error.getMessage().contains("synthetic-config-value"));
            assertNull(error.getCause());
        }
    }
}
