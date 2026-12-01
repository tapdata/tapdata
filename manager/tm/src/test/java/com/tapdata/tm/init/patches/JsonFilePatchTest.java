package com.tapdata.tm.init.patches;

import com.mongodb.MongoCommandException;
import com.mongodb.ServerAddress;
import com.mongodb.client.ListIndexesIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.tapdata.tm.init.PatchType;
import com.tapdata.tm.init.PatchTypeEnums;
import com.tapdata.tm.init.PatchVersion;
import io.tapdata.utils.AppType;
import org.bson.BsonDocument;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.mongodb.core.MongoTemplate;

import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class JsonFilePatchTest {

    @Test
    void shouldSkipEquivalentAuditIndexesEvenWhenVersionAndBackgroundDiffer() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        mockCollectionIndexes(mongoTemplate, "UserLogs", List.of(
                new Document("v", 2).append("key", new Document("_id", 1)).append("name", "_id_"),
                new Document("v", 2).append("key", new Document("eventId", 1)).append("name", "eventId_1").append("sparse", true),
                new Document("v", 2).append("key", new Document("operationId", 1).append("timestamp", 1))
                        .append("name", "operationId_1_timestamp_1").append("sparse", true),
                new Document("v", 2).append("key", new Document("type", 1).append("timestamp", -1).append("eventId", -1))
                        .append("name", "type_1_timestamp_-1_eventId_-1")
        ));
        mockCollectionIndexes(mongoTemplate, "AuditOperations", List.of(
                new Document("v", 2).append("key", new Document("_id", 1)).append("name", "_id_"),
                new Document("v", 2).append("key", new Document("createdAt", 1)).append("name", "createdAt_ttl")
                        .append("expireAfterSeconds", 604800L)
        ));

        String script = """
                [
                  {
                    "createIndexes": "UserLogs",
                    "indexes": [
                      { "name": "eventId_1", "key": { "eventId": 1 }, "background": true, "sparse": true },
                      { "name": "operationId_1_timestamp_1", "key": { "operationId": 1, "timestamp": 1 }, "background": true, "sparse": true },
                      { "name": "type_1_timestamp_-1_eventId_-1", "key": { "type": 1, "timestamp": -1, "eventId": -1 }, "background": true }
                    ]
                  },
                  {
                    "createIndexes": "AuditOperations",
                    "indexes": [
                      { "name": "createdAt_ttl", "key": { "createdAt": 1 }, "expireAfterSeconds": 604800, "background": true }
                    ]
                  }
                ]
                """;

        newPatch(mongoTemplate, script).run();

        verify(mongoTemplate, never()).executeCommand(anyString());
    }

    @Test
    void shouldTreatDifferentNumericRepresentationsInKeyAsEquivalent() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        mockCollectionIndexes(mongoTemplate, "UserLogs", List.of(
                new Document("v", 2).append("key", new Document("eventId", 1.0d).append("timestamp", -1.0d))
                        .append("name", "eventId_1_timestamp_-1")
        ));

        String script = """
                [
                  {
                    "createIndexes": "UserLogs",
                    "indexes": [
                      { "name": "eventId_1_timestamp_-1", "key": { "eventId": 1, "timestamp": -1 }, "background": true }
                    ]
                  }
                ]
                """;

        newPatch(mongoTemplate, script).run();

        verify(mongoTemplate, never()).executeCommand(anyString());
    }

    @Test
    void shouldDropAndRecreateWhenCompoundKeyOrderChanges() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        mockCollectionIndexes(mongoTemplate, "UserLogs", List.of(
                new Document("v", 2).append("key", new Document("timestamp", 1).append("operationId", 1))
                        .append("name", "operationId_1_timestamp_1").append("sparse", true)
        ));

        String script = """
                [
                  {
                    "createIndexes": "UserLogs",
                    "indexes": [
                      { "name": "operationId_1_timestamp_1", "key": { "operationId": 1, "timestamp": 1 }, "background": true, "sparse": true }
                    ]
                  }
                ]
                """;

        newPatch(mongoTemplate, script).run();

        ArgumentCaptor<String> commands = ArgumentCaptor.forClass(String.class);
        verify(mongoTemplate, times(2)).executeCommand(commands.capture());
        assertTrue(commands.getAllValues().get(0).contains("dropIndexes"));
        assertTrue(commands.getAllValues().get(1).contains("createIndexes"));
    }

    @Test
    void shouldDropAndRecreateWhenSemanticIndexOptionsChange() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        mockCollectionIndexes(mongoTemplate, "AuditOperations", List.of(
                new Document("v", 2).append("key", new Document("createdAt", 1)).append("name", "createdAt_ttl")
                        .append("expireAfterSeconds", 86400L)
        ));

        String script = """
                [
                  {
                    "createIndexes": "AuditOperations",
                    "indexes": [
                      { "name": "createdAt_ttl", "key": { "createdAt": 1 }, "expireAfterSeconds": 604800, "background": true }
                    ]
                  }
                ]
                """;

        newPatch(mongoTemplate, script).run();

        ArgumentCaptor<String> commands = ArgumentCaptor.forClass(String.class);
        verify(mongoTemplate, times(2)).executeCommand(commands.capture());
        assertTrue(commands.getAllValues().get(0).contains("dropIndexes"));
        assertTrue(commands.getAllValues().get(1).contains("createIndexes"));
    }

    @Test
    void shouldSkipWhenEquivalentIndexExistsUnderDifferentName() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        mockCollectionIndexes(mongoTemplate, "UserLogs", List.of(
                new Document("v", 2).append("key", new Document("eventId", 1))
                        .append("name", "legacy_event_idx").append("sparse", true)
        ));

        String script = """
                [
                  {
                    "createIndexes": "UserLogs",
                    "indexes": [
                      { "name": "eventId_1", "key": { "eventId": 1 }, "background": true, "sparse": true }
                    ]
                  }
                ]
                """;

        newPatch(mongoTemplate, script).run();

        verify(mongoTemplate, never()).executeCommand(anyString());
    }

    @Test
    void shouldCreateWithoutDropWhenIndexDoesNotExist() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        mockCollectionIndexes(mongoTemplate, "UserLogs", List.of(
                new Document("v", 2).append("key", new Document("_id", 1)).append("name", "_id_")
        ));

        String script = """
                [
                  {
                    "createIndexes": "UserLogs",
                    "indexes": [
                      { "name": "eventId_1", "key": { "eventId": 1 }, "background": true, "sparse": true }
                    ]
                  }
                ]
                """;

        newPatch(mongoTemplate, script).run();

        ArgumentCaptor<String> commands = ArgumentCaptor.forClass(String.class);
        verify(mongoTemplate, times(1)).executeCommand(commands.capture());
        String cmd = commands.getValue();
        assertFalse(cmd.contains("dropIndexes"));
        assertTrue(cmd.contains("createIndexes"));
        assertTrue(cmd.contains("eventId_1"));
    }

    @Test
    void shouldCreateNewIndexMatchingOldDefinitionOfPlannedDropIndexWhenListedAfter() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        mockCollectionIndexes(mongoTemplate, "UserLogs", List.of(
                new Document("v", 2).append("key", new Document("_id", 1)).append("name", "_id_"),
                new Document("v", 2).append("key", new Document("x", 1).append("y", 1)).append("name", "a")
        ));

        String script = """
                [
                  {
                    "createIndexes": "UserLogs",
                    "indexes": [
                      { "name": "a", "key": { "x": 1 }, "background": true },
                      { "name": "b", "key": { "x": 1, "y": 1 }, "background": true }
                    ]
                  }
                ]
                """;

        newPatch(mongoTemplate, script).run();

        ArgumentCaptor<String> commands = ArgumentCaptor.forClass(String.class);
        verify(mongoTemplate, times(2)).executeCommand(commands.capture());
        String dropCmd = commands.getAllValues().get(0);
        String createCmd = commands.getAllValues().get(1);
        assertTrue(dropCmd.contains("dropIndexes") && dropCmd.contains("\"a\""));
        assertTrue(createCmd.contains("createIndexes") && createCmd.contains("\"a\"") && createCmd.contains("\"b\""));
    }

    @Test
    void shouldCreateNewIndexMatchingOldDefinitionOfPlannedDropIndexWhenListedBefore() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        mockCollectionIndexes(mongoTemplate, "UserLogs", List.of(
                new Document("v", 2).append("key", new Document("_id", 1)).append("name", "_id_"),
                new Document("v", 2).append("key", new Document("x", 1).append("y", 1)).append("name", "a")
        ));

        String script = """
                [
                  {
                    "createIndexes": "UserLogs",
                    "indexes": [
                      { "name": "b", "key": { "x": 1, "y": 1 }, "background": true },
                      { "name": "a", "key": { "x": 1 }, "background": true }
                    ]
                  }
                ]
                """;

        newPatch(mongoTemplate, script).run();

        ArgumentCaptor<String> commands = ArgumentCaptor.forClass(String.class);
        verify(mongoTemplate, times(2)).executeCommand(commands.capture());
        String dropCmd = commands.getAllValues().get(0);
        String createCmd = commands.getAllValues().get(1);
        assertTrue(dropCmd.contains("dropIndexes") && dropCmd.contains("\"a\""));
        assertTrue(createCmd.contains("createIndexes") && createCmd.contains("\"b\"") && createCmd.contains("\"a\""));
    }

    @Test
    void shouldSkipEquivalentTextIndexWithRealMongoOptionKeys() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        mockCollectionIndexes(mongoTemplate, "Logs", List.of(
                new Document("v", 2)
                        .append("key", new Document("_fts", "text").append("_ftsx", 1))
                        .append("name", "level_text_message_text")
                        .append("weights", new Document("level", 1).append("message", 1))
                        .append("default_language", "english")
                        .append("language_override", "language")
                        .append("textIndexVersion", 3L)
        ));

        String script = """
                [
                  {
                    "createIndexes": "Logs",
                    "indexes": [
                      {
                        "name": "level_text_message_text",
                        "key": { "_fts": "text", "_ftsx": 1 },
                        "textIndexVersion": 3,
                        "background": true,
                        "weights": { "message": 1, "level": 1 },
                        "default_language": "english",
                        "language_override": "language"
                      }
                    ]
                  }
                ]
                """;

        newPatch(mongoTemplate, script).run();

        verify(mongoTemplate, never()).executeCommand(anyString());
    }

    @Test
    void shouldDropAndRecreateWhenTextIndexDefaultLanguageChanges() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        mockCollectionIndexes(mongoTemplate, "Logs", List.of(
                new Document("v", 2)
                        .append("key", new Document("_fts", "text").append("_ftsx", 1))
                        .append("name", "level_text_message_text")
                        .append("weights", new Document("level", 1).append("message", 1))
                        .append("default_language", "english")
                        .append("language_override", "language")
                        .append("textIndexVersion", 3)
        ));

        String script = """
                [
                  {
                    "createIndexes": "Logs",
                    "indexes": [
                      {
                        "name": "level_text_message_text",
                        "key": { "_fts": "text", "_ftsx": 1 },
                        "textIndexVersion": 3,
                        "background": true,
                        "weights": { "level": 1, "message": 1 },
                        "default_language": "none",
                        "language_override": "language"
                      }
                    ]
                  }
                ]
                """;

        newPatch(mongoTemplate, script).run();

        ArgumentCaptor<String> commands = ArgumentCaptor.forClass(String.class);
        verify(mongoTemplate, times(2)).executeCommand(commands.capture());
        assertTrue(commands.getAllValues().get(0).contains("dropIndexes"));
        assertTrue(commands.getAllValues().get(1).contains("createIndexes"));
    }

    @Test
    void shouldDropAndRecreateWhenTextIndexLanguageOverrideChanges() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        mockCollectionIndexes(mongoTemplate, "Logs", List.of(
                new Document("v", 2)
                        .append("key", new Document("_fts", "text").append("_ftsx", 1))
                        .append("name", "level_text_message_text")
                        .append("weights", new Document("level", 1).append("message", 1))
                        .append("default_language", "english")
                        .append("language_override", "language")
                        .append("textIndexVersion", 3)
        ));

        String script = """
                [
                  {
                    "createIndexes": "Logs",
                    "indexes": [
                      {
                        "name": "level_text_message_text",
                        "key": { "_fts": "text", "_ftsx": 1 },
                        "textIndexVersion": 3,
                        "background": true,
                        "weights": { "level": 1, "message": 1 },
                        "default_language": "english",
                        "language_override": "lang"
                      }
                    ]
                  }
                ]
                """;

        newPatch(mongoTemplate, script).run();

        ArgumentCaptor<String> commands = ArgumentCaptor.forClass(String.class);
        verify(mongoTemplate, times(2)).executeCommand(commands.capture());
        assertTrue(commands.getAllValues().get(0).contains("dropIndexes"));
        assertTrue(commands.getAllValues().get(1).contains("createIndexes"));
    }

    @Test
    void shouldDropAndRecreateWhenTextIndexVersionChanges() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        mockCollectionIndexes(mongoTemplate, "Logs", List.of(
                new Document("v", 2)
                        .append("key", new Document("_fts", "text").append("_ftsx", 1))
                        .append("name", "level_text_message_text")
                        .append("weights", new Document("level", 1))
                        .append("default_language", "english")
                        .append("language_override", "language")
                        .append("textIndexVersion", 2)
        ));

        String script = """
                [
                  {
                    "createIndexes": "Logs",
                    "indexes": [
                      {
                        "name": "level_text_message_text",
                        "key": { "_fts": "text", "_ftsx": 1 },
                        "textIndexVersion": 3,
                        "weights": { "level": 1 },
                        "default_language": "english",
                        "language_override": "language"
                      }
                    ]
                  }
                ]
                """;

        newPatch(mongoTemplate, script).run();

        ArgumentCaptor<String> commands = ArgumentCaptor.forClass(String.class);
        verify(mongoTemplate, times(2)).executeCommand(commands.capture());
        assertTrue(commands.getAllValues().get(0).contains("dropIndexes"));
        assertTrue(commands.getAllValues().get(1).contains("createIndexes"));
    }

    @Test
    void shouldDropAndRecreateWhen2dsphereIndexVersionChanges() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        mockCollectionIndexes(mongoTemplate, "Locations", List.of(
                new Document("v", 2)
                        .append("key", new Document("loc", "2dsphere"))
                        .append("name", "loc_2dsphere")
                        .append("2dsphereIndexVersion", 2)
        ));

        String script = """
                [
                  {
                    "createIndexes": "Locations",
                    "indexes": [
                      {
                        "name": "loc_2dsphere",
                        "key": { "loc": "2dsphere" },
                        "2dsphereIndexVersion": 3,
                        "background": true
                      }
                    ]
                  }
                ]
                """;

        newPatch(mongoTemplate, script).run();

        ArgumentCaptor<String> commands = ArgumentCaptor.forClass(String.class);
        verify(mongoTemplate, times(2)).executeCommand(commands.capture());
        assertTrue(commands.getAllValues().get(0).contains("dropIndexes"));
        assertTrue(commands.getAllValues().get(1).contains("createIndexes"));
    }

    @Test
    void shouldDropAndRecreateWhenCollationChanges() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        mockCollectionIndexes(mongoTemplate, "Users", List.of(
                new Document("v", 2)
                        .append("key", new Document("name", 1))
                        .append("name", "name_1")
                        .append("collation", new Document("locale", "en").append("strength", 2))
        ));

        String script = """
                [
                  {
                    "createIndexes": "Users",
                    "indexes": [
                      {
                        "name": "name_1",
                        "key": { "name": 1 },
                        "collation": { "locale": "zh", "strength": 2 },
                        "background": true
                      }
                    ]
                  }
                ]
                """;

        newPatch(mongoTemplate, script).run();

        ArgumentCaptor<String> commands = ArgumentCaptor.forClass(String.class);
        verify(mongoTemplate, times(2)).executeCommand(commands.capture());
        assertTrue(commands.getAllValues().get(0).contains("dropIndexes"));
        assertTrue(commands.getAllValues().get(1).contains("createIndexes"));
    }

    @Test
    void shouldCreateNewIndexMatchingOldDefinitionOfPlannedDropIndexAcrossMultipleCreateBlocks() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        mockCollectionIndexes(mongoTemplate, "UserLogs", List.of(
                new Document("v", 2).append("key", new Document("_id", 1)).append("name", "_id_"),
                new Document("v", 2).append("key", new Document("x", 1).append("y", 1)).append("name", "a")
        ));

        String script = """
                [
                  {
                    "createIndexes": "UserLogs",
                    "indexes": [
                      { "name": "b", "key": { "x": 1, "y": 1 }, "background": true }
                    ]
                  },
                  {
                    "createIndexes": "UserLogs",
                    "indexes": [
                      { "name": "a", "key": { "x": 1 }, "background": true }
                    ]
                  }
                ]
                """;

        newPatch(mongoTemplate, script).run();

        verify(mongoTemplate, times(1)).getCollection("UserLogs");
        ArgumentCaptor<String> commands = ArgumentCaptor.forClass(String.class);
        verify(mongoTemplate, times(3)).executeCommand(commands.capture());
        assertTrue(commands.getAllValues().get(0).contains("dropIndexes") && commands.getAllValues().get(0).contains("\"a\""));
        assertTrue(commands.getAllValues().get(1).contains("createIndexes") && commands.getAllValues().get(1).contains("\"b\""));
        assertTrue(commands.getAllValues().get(2).contains("createIndexes") && commands.getAllValues().get(2).contains("\"a\""));
    }

    @Test
    void shouldAccumulateCommandExceptionsAndThrowAtEndForTrackedVersion() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        when(mongoTemplate.executeCommand(anyString()))
                .thenThrow(new IllegalStateException("NotWritablePrimary"))
                .thenReturn(new Document("ok", 1.0d))
                .thenThrow(new IllegalStateException("WriteConcernTimeout"));

        String script = """
                [
                  { "update": "Settings", "updates": [{ "q": { "key": "a" }, "u": { "$set": { "value": 1 } }, "upsert": true }] },
                  { "update": "Permission", "updates": [{ "q": { "name": "b" }, "u": { "$set": { "status": "enable" } }, "upsert": true }] },
                  { "update": "RoleMapping", "updates": [{ "q": { "principalId": "b" }, "u": { "$set": { "self_only": false } }, "upsert": true }] }
                ]
                """;

        RuntimeException ex = assertThrows(RuntimeException.class, () -> newPatch(mongoTemplate, script).run());

        verify(mongoTemplate, times(3)).executeCommand(anyString());
        assertTrue(ex.getMessage().contains("4.25-4.json"));
        assertTrue(ex.getMessage().contains("2 command error(s)"));
        assertTrue(ex.getMessage().contains("NotWritablePrimary"));
        assertEquals(1, ex.getSuppressed().length);
        assertTrue(ex.getSuppressed()[0].getMessage().contains("WriteConcernTimeout"));
    }

    @Test
    void shouldThrowWhenTrackedVersionCommandReturnsWriteErrorsOrWriteConcernErrorOrOkZero() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        when(mongoTemplate.executeCommand(anyString()))
                .thenReturn(new Document("ok", 1.0d)
                        .append("writeErrors", List.of(new Document("code", 11000).append("codeName", "DuplicateKey").append("errmsg", "dup key"))))
                .thenReturn(new Document("ok", 1.0d)
                        .append("writeConcernError", new Document("code", 64).append("codeName", "WriteConcernFailed").append("errmsg", "waiting for replication timed out")))
                .thenReturn(new Document("ok", 0.0d).append("codeName", "NotWritablePrimary").append("errmsg", "not primary"));

        String script = """
                [
                  { "update": "Settings", "updates": [{ "q": { "key": "a" }, "u": { "$set": { "value": 1 } }, "upsert": true }] },
                  { "update": "Permission", "updates": [{ "q": { "name": "b" }, "u": { "$set": { "status": "enable" } }, "upsert": true }] },
                  { "update": "RoleMapping", "updates": [{ "q": { "principalId": "b" }, "u": { "$set": { "self_only": false } }, "upsert": true }] }
                ]
                """;

        RuntimeException ex = assertThrows(RuntimeException.class, () -> newPatch(mongoTemplate, script).run());

        verify(mongoTemplate, times(3)).executeCommand(anyString());
        assertTrue(ex.getMessage().contains("3 command error(s)"));
        assertTrue(ex.getMessage().contains("writeErrors"));
        assertEquals(2, ex.getSuppressed().length);
        assertTrue(ex.getSuppressed()[0].getMessage().contains("writeConcernError"));
        assertTrue(ex.getSuppressed()[1].getMessage().contains("ok=0"));
    }

    @Test
    void shouldPreserveLenientBehaviorForUntrackedHistoricalVersions() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        when(mongoTemplate.executeCommand(anyString()))
                .thenThrow(new IllegalStateException("legacy duplicate command"))
                .thenReturn(new Document("ok", 1.0d)
                        .append("writeErrors", List.of(new Document("code", 11000).append("errmsg", "dup"))));

        String script = """
                [
                  { "update": "Settings", "updates": [{ "q": { "key": "a" }, "u": { "$set": { "value": 1 } }, "upsert": true }] },
                  { "update": "Permission", "updates": [{ "q": { "name": "b" }, "u": { "$set": { "status": "enable" } }, "upsert": true }] }
                ]
                """;

        JsonFilePatch historicalDaasPatch = new JsonFilePatch(
                new PatchType(AppType.DAAS, PatchTypeEnums.Script),
                PatchVersion.valueOf("4.25-1"),
                "4.25-1.json",
                script,
                Collections.emptyMap(),
                mongoTemplate
        );
        assertDoesNotThrow(historicalDaasPatch::run);
        assertDoesNotThrow(() -> historicalDaasPatch.executeCommand("{\"ping\": 1}"));

        JsonFilePatch historicalDfsPatch = new JsonFilePatch(
                new PatchType(AppType.DFS, PatchTypeEnums.Script),
                PatchVersion.valueOf("3.20-1"),
                "3.20-1.json",
                script,
                Collections.emptyMap(),
                mongoTemplate
        );
        assertDoesNotThrow(historicalDfsPatch::run);
    }

    @Test
    void shouldThrowOnDirectExecuteCommandForTrackedPatch() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        when(mongoTemplate.executeCommand(anyString()))
                .thenThrow(new IllegalStateException("NotWritablePrimary"));

        JsonFilePatch trackedPatch = newPatch(mongoTemplate, "[]");
        RuntimeException ex = assertThrows(RuntimeException.class, () -> trackedPatch.executeCommand("{\"ping\": 1}"));
        assertTrue(ex.getMessage().contains("NotWritablePrimary"));
    }

    @Test
    void shouldSplitCreateIndexesAndPreserveConflictingIndexOnIndexOptionsConflictInStrictTrackedMode() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        mockCollectionIndexes(mongoTemplate, "UserLogs", List.of(
                new Document("v", 2).append("key", new Document("_id", 1)).append("name", "_id_"),
                new Document("v", 2).append("key", new Document("eventId", 1)).append("name", "eventId")
        ));

        MongoCommandException optionsConflictEx = new MongoCommandException(
                new BsonDocument("ok", new BsonDouble(0.0))
                        .append("code", new BsonInt32(85))
                        .append("codeName", new BsonString("IndexOptionsConflict"))
                        .append("errmsg", new BsonString("Index already exists with a different name: eventId")),
                new ServerAddress("127.0.0.1", 27017)
        );
        when(mongoTemplate.executeCommand(anyString())).thenAnswer(invocation -> {
            String cmd = invocation.getArgument(0, String.class);
            if (cmd.contains("\"eventId_1\"")) {
                throw new RuntimeException("wrapped spring data exception", optionsConflictEx);
            }
            return new Document("ok", 1.0d);
        });

        String script = """
                [
                  {
                    "createIndexes": "UserLogs",
                    "indexes": [
                      { "name": "eventId_1", "key": { "eventId": 1 }, "background": true, "sparse": true },
                      { "name": "operationId_1_timestamp_1", "key": { "operationId": 1, "timestamp": 1 }, "background": true, "sparse": true },
                      { "name": "type_1_timestamp_-1_eventId_-1", "key": { "type": 1, "timestamp": -1, "eventId": -1 }, "background": true }
                    ]
                  }
                ]
                """;

        assertDoesNotThrow(() -> newPatch(mongoTemplate, script).run());

        ArgumentCaptor<String> commands = ArgumentCaptor.forClass(String.class);
        verify(mongoTemplate, times(4)).executeCommand(commands.capture());
        List<String> executed = commands.getAllValues();
        assertTrue(executed.stream().noneMatch(cmd -> cmd.contains("dropIndexes")));
        assertTrue(executed.get(0).contains("\"eventId_1\"") && executed.get(0).contains("\"operationId_1_timestamp_1\""));
        assertTrue(executed.get(1).contains("\"eventId_1\"") && !executed.get(1).contains("\"operationId_1_timestamp_1\""));
        assertTrue(executed.get(2).contains("\"operationId_1_timestamp_1\"") && !executed.get(2).contains("\"eventId_1\""));
        assertTrue(executed.get(3).contains("\"type_1_timestamp_-1_eventId_-1\"") && !executed.get(3).contains("\"eventId_1\""));
    }

    @Test
    void shouldSplitAndTolerateIndexKeySpecsConflictDocumentWithoutResendingSingleIndex() {
        // 多索引批次遇到 ok=0/code=86 返回时拆单重试，放行其余无冲突索引
        MongoTemplate batchTemplate = mock(MongoTemplate.class);
        mockCollectionIndexes(batchTemplate, "UserLogs", List.of(
                new Document("v", 2).append("key", new Document("_id", 1)).append("name", "_id_"),
                new Document("v", 2).append("key", new Document("eventId", 1)).append("name", "eventId")
        ));
        Document conflictDoc = new Document("ok", 0.0d)
                .append("code", 86)
                .append("codeName", "IndexKeySpecsConflict")
                .append("errmsg", "existing index has same key with different specs");
        when(batchTemplate.executeCommand(anyString())).thenAnswer(invocation -> {
            String cmd = invocation.getArgument(0, String.class);
            return cmd.contains("\"eventId_1\"") ? conflictDoc : new Document("ok", 1.0d);
        });

        String multiScript = """
                [
                  {
                    "createIndexes": "UserLogs",
                    "indexes": [
                      { "name": "eventId_1", "key": { "eventId": 1 }, "background": true, "sparse": true },
                      { "name": "operationId_1_timestamp_1", "key": { "operationId": 1, "timestamp": 1 }, "background": true, "sparse": true }
                    ]
                  }
                ]
                """;
        assertDoesNotThrow(() -> newPatch(batchTemplate, multiScript).run());
        ArgumentCaptor<String> batchCommands = ArgumentCaptor.forClass(String.class);
        verify(batchTemplate, times(3)).executeCommand(batchCommands.capture());
        assertTrue(batchCommands.getAllValues().stream().noneMatch(cmd -> cmd.contains("dropIndexes")));
        assertTrue(batchCommands.getAllValues().get(2).contains("\"operationId_1_timestamp_1\"")
                && !batchCommands.getAllValues().get(2).contains("\"eventId_1\""));

        // 单索引批次遇到 85/86 时直接 warn 保留现场索引，不重复重发
        MongoTemplate singleTemplate = mock(MongoTemplate.class);
        mockCollectionIndexes(singleTemplate, "AuditOperations", List.of(
                new Document("v", 2).append("key", new Document("_id", 1)).append("name", "_id_"),
                new Document("v", 2).append("key", new Document("createdAt", 1)).append("name", "createdAt_1")
        ));
        when(singleTemplate.executeCommand(anyString())).thenReturn(conflictDoc);

        String singleScript = """
                [
                  {
                    "createIndexes": "AuditOperations",
                    "indexes": [
                      { "name": "createdAt_ttl", "key": { "createdAt": 1 }, "expireAfterSeconds": 604800, "background": true }
                    ]
                  }
                ]
                """;
        assertDoesNotThrow(() -> newPatch(singleTemplate, singleScript).run());
        verify(singleTemplate, times(1)).executeCommand(anyString());
    }

    @Test
    void shouldStillThrowNonConflictErrorEncounteredDuringSingleIndexRetryInStrictTrackedMode() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        mockCollectionIndexes(mongoTemplate, "UserLogs", List.of(
                new Document("v", 2).append("key", new Document("_id", 1)).append("name", "_id_"),
                new Document("v", 2).append("key", new Document("eventId", 1)).append("name", "eventId")
        ));
        MongoCommandException optionsConflictEx = new MongoCommandException(
                new BsonDocument("ok", new BsonDouble(0.0))
                        .append("code", new BsonInt32(85))
                        .append("codeName", new BsonString("IndexOptionsConflict"))
                        .append("errmsg", new BsonString("Index already exists with a different name: eventId")),
                new ServerAddress("127.0.0.1", 27017)
        );
        when(mongoTemplate.executeCommand(anyString())).thenAnswer(invocation -> {
            String cmd = invocation.getArgument(0, String.class);
            if (cmd.contains("\"eventId_1\"")) {
                throw optionsConflictEx;
            }
            if (cmd.contains("\"type_1_timestamp_-1_eventId_-1\"")) {
                return new Document("ok", 0.0d)
                        .append("code", 10107)
                        .append("codeName", "NotWritablePrimary")
                        .append("errmsg", "not primary");
            }
            return new Document("ok", 1.0d);
        });

        String script = """
                [
                  {
                    "createIndexes": "UserLogs",
                    "indexes": [
                      { "name": "eventId_1", "key": { "eventId": 1 }, "background": true, "sparse": true },
                      { "name": "operationId_1_timestamp_1", "key": { "operationId": 1, "timestamp": 1 }, "background": true, "sparse": true },
                      { "name": "type_1_timestamp_-1_eventId_-1", "key": { "type": 1, "timestamp": -1, "eventId": -1 }, "background": true }
                    ]
                  }
                ]
                """;

        RuntimeException ex = assertThrows(RuntimeException.class, () -> newPatch(mongoTemplate, script).run());
        assertTrue(ex.getMessage().contains("NotWritablePrimary"));
        verify(mongoTemplate, times(4)).executeCommand(anyString());
    }

    @Test
    void shouldPreserveDifferentNamedExistingIndexWithoutDroppingInUntrackedHistoricalMode() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        mockCollectionIndexes(mongoTemplate, "UserLogs", List.of(
                new Document("v", 2).append("key", new Document("_id", 1)).append("name", "_id_"),
                new Document("v", 2).append("key", new Document("eventId", 1)).append("name", "eventId")
        ));
        when(mongoTemplate.executeCommand(anyString())).thenAnswer(invocation -> {
            String cmd = invocation.getArgument(0, String.class);
            if (cmd.contains("\"eventId_1\"")) {
                return new Document("ok", 0.0d).append("code", 85).append("codeName", "IndexOptionsConflict");
            }
            return new Document("ok", 1.0d);
        });

        String script = """
                [
                  {
                    "createIndexes": "UserLogs",
                    "indexes": [
                      { "name": "eventId_1", "key": { "eventId": 1 }, "background": true, "sparse": true },
                      { "name": "operationId_1_timestamp_1", "key": { "operationId": 1, "timestamp": 1 }, "background": true, "sparse": true }
                    ]
                  }
                ]
                """;

        JsonFilePatch historicalPatch = new JsonFilePatch(
                new PatchType(AppType.DAAS, PatchTypeEnums.Script),
                PatchVersion.valueOf("4.25-1"),
                "4.25-1.json",
                script,
                Collections.emptyMap(),
                mongoTemplate
        );
        assertDoesNotThrow(historicalPatch::run);
        ArgumentCaptor<String> commands = ArgumentCaptor.forClass(String.class);
        verify(mongoTemplate, times(3)).executeCommand(commands.capture());
        assertTrue(commands.getAllValues().stream().noneMatch(cmd -> cmd.contains("dropIndexes")));
    }

    @Test
    void shouldNotDropDifferentNamedIndexWhenKeyDirectionDiffers() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        mockCollectionIndexes(mongoTemplate, "UserLogs", List.of(
                new Document("v", 2).append("key", new Document("_id", 1)).append("name", "_id_"),
                new Document("v", 2).append("key", new Document("eventId", -1)).append("name", "eventId_desc")
        ));
        when(mongoTemplate.executeCommand(anyString())).thenReturn(new Document("ok", 1.0d));

        String script = """
                [
                  {
                    "createIndexes": "UserLogs",
                    "indexes": [
                      { "name": "eventId_1", "key": { "eventId": 1 }, "background": true, "sparse": true }
                    ]
                  }
                ]
                """;

        assertDoesNotThrow(() -> newPatch(mongoTemplate, script).run());

        ArgumentCaptor<String> commands = ArgumentCaptor.forClass(String.class);
        verify(mongoTemplate, times(1)).executeCommand(commands.capture());
        assertFalse(commands.getValue().contains("dropIndexes"));
        assertTrue(commands.getValue().contains("createIndexes") && commands.getValue().contains("\"eventId_1\""));
    }

    @Test
    void shouldTolerateConcurrentIndexNotFoundDuringDropIndexesInStrictTrackedMode() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        mockCollectionIndexes(mongoTemplate, "UserLogs", List.of(
                new Document("v", 2).append("key", new Document("_id", 1)).append("name", "_id_"),
                new Document("v", 2).append("key", new Document("legacyFlag", 1)).append("name", "explicit_old"),
                new Document("v", 2).append("key", new Document("eventId", 1)).append("name", "eventId_1")
        ));

        MongoCommandException indexNotFoundEx = new MongoCommandException(
                new BsonDocument("ok", new BsonDouble(0.0))
                        .append("code", new BsonInt32(27))
                        .append("codeName", new BsonString("IndexNotFound"))
                        .append("errmsg", new BsonString("index not found with name [explicit_old]")),
                new ServerAddress("127.0.0.1", 27017)
        );
        when(mongoTemplate.executeCommand(anyString()))
                .thenThrow(new RuntimeException("wrapped spring data exception", indexNotFoundEx))
                .thenReturn(new Document("ok", 0.0d)
                        .append("code", 27)
                        .append("codeName", "IndexNotFound")
                        .append("errmsg", "index not found with name [eventId_1]"))
                .thenReturn(new Document("ok", 1.0d));

        String script = """
                [
                  { "dropIndexes": "UserLogs", "index": "explicit_old" },
                  {
                    "createIndexes": "UserLogs",
                    "indexes": [
                      { "name": "eventId_1", "key": { "eventId": 1 }, "background": true, "sparse": true }
                    ]
                  }
                ]
                """;

        assertDoesNotThrow(() -> newPatch(mongoTemplate, script).run());
        verify(mongoTemplate, times(3)).executeCommand(anyString());
    }

    @Test
    void shouldStillThrowWhenDropIndexesFailsWithNonIndexNotFoundErrorInStrictTrackedMode() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        mockCollectionIndexes(mongoTemplate, "UserLogs", List.of(
                new Document("v", 2).append("key", new Document("_id", 1)).append("name", "_id_"),
                new Document("v", 2).append("key", new Document("eventId", 1)).append("name", "eventId_1")
        ));
        when(mongoTemplate.executeCommand(anyString()))
                .thenReturn(new Document("ok", 0.0d)
                        .append("code", 10107)
                        .append("codeName", "NotWritablePrimary")
                        .append("errmsg", "not primary"))
                .thenReturn(new Document("ok", 1.0d));

        String script = """
                [
                  {
                    "createIndexes": "UserLogs",
                    "indexes": [
                      { "name": "eventId_1", "key": { "eventId": 1 }, "background": true, "sparse": true }
                    ]
                  }
                ]
                """;

        RuntimeException ex = assertThrows(RuntimeException.class, () -> newPatch(mongoTemplate, script).run());
        assertTrue(ex.getMessage().contains("NotWritablePrimary"));
    }

    @Test
    void shouldRetryTrackedUpsertUpdateOnConcurrentDuplicateKeyAndSucceed() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        when(mongoTemplate.executeCommand(anyString()))
                .thenReturn(new Document("ok", 1.0d)
                        .append("writeErrors", List.of(
                                new Document("index", 0).append("code", 11000).append("codeName", "DuplicateKey").append("errmsg", "E11000 duplicate key"))))
                .thenReturn(new Document("ok", 1.0d).append("n", 2).append("nModified", 1));

        String script = """
                [
                  {
                    "update": "Permission",
                    "updates": [
                      { "q": { "name": "v2_audit_log_export" }, "u": { "$set": { "status": "enable" } }, "upsert": true },
                      { "q": { "name": "v2_audit_log_view" }, "u": { "$set": { "status": "enable" } }, "upsert": true }
                    ]
                  }
                ]
                """;

        assertDoesNotThrow(() -> newPatch(mongoTemplate, script).run());
        verify(mongoTemplate, times(2)).executeCommand(anyString());
    }

    @Test
    void shouldContinueRetryingTrackedUpsertWhenDuplicateKeyIndexAdvances() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        when(mongoTemplate.executeCommand(anyString()))
                .thenReturn(new Document("ok", 1.0d)
                        .append("writeErrors", List.of(
                                new Document("index", 0).append("code", 11000).append("codeName", "DuplicateKey").append("errmsg", "dup 0"))))
                .thenReturn(new Document("ok", 1.0d)
                        .append("writeErrors", List.of(
                                new Document("index", 1).append("code", 11000).append("codeName", "DuplicateKey").append("errmsg", "dup 1"))))
                .thenReturn(new Document("ok", 1.0d).append("n", 2).append("nModified", 2));

        String script = """
                [
                  {
                    "update": "Permission",
                    "updates": [
                      { "q": { "name": "v2_audit_log_export" }, "u": { "$set": { "status": "enable" } }, "upsert": true },
                      { "q": { "name": "v2_audit_log_view" }, "u": { "$set": { "status": "enable" } }, "upsert": true }
                    ]
                  }
                ]
                """;

        assertDoesNotThrow(() -> newPatch(mongoTemplate, script).run());
        verify(mongoTemplate, times(3)).executeCommand(anyString());
    }

    @Test
    void shouldFailImmediatelyWhenTrackedUpsertHitsDuplicateKeyAtSameIndexTwice() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        Document dupAtZero = new Document("ok", 1.0d)
                .append("writeErrors", List.of(
                        new Document("index", 0).append("code", 11000).append("codeName", "DuplicateKey").append("errmsg", "persistent dup")));
        when(mongoTemplate.executeCommand(anyString()))
                .thenReturn(dupAtZero)
                .thenReturn(dupAtZero);

        String script = """
                [
                  {
                    "update": "Permission",
                    "updates": [
                      { "q": { "name": "v2_audit_log_export" }, "u": { "$set": { "status": "enable" } }, "upsert": true },
                      { "q": { "name": "v2_audit_log_view" }, "u": { "$set": { "status": "enable" } }, "upsert": true }
                    ]
                  }
                ]
                """;

        RuntimeException ex = assertThrows(RuntimeException.class, () -> newPatch(mongoTemplate, script).run());
        assertTrue(ex.getMessage().contains("DuplicateKey"));
        verify(mongoTemplate, times(2)).executeCommand(anyString());
    }

    @Test
    void shouldNotRetryTrackedUpdateDuplicateKeyWhenFailingSpecIsNotUpsert() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        when(mongoTemplate.executeCommand(anyString()))
                .thenReturn(new Document("ok", 1.0d)
                        .append("writeErrors", List.of(
                                new Document("index", 0).append("code", 11000).append("codeName", "DuplicateKey").append("errmsg", "non-upsert dup"))));

        String script = """
                [
                  {
                    "update": "Permission",
                    "updates": [
                      { "q": { "name": "v2_audit_log_export" }, "u": { "$set": { "status": "enable" } }, "upsert": false },
                      { "q": { "name": "v2_audit_log_view" }, "u": { "$set": { "status": "enable" } }, "upsert": true }
                    ]
                  }
                ]
                """;

        RuntimeException ex = assertThrows(RuntimeException.class, () -> newPatch(mongoTemplate, script).run());
        assertTrue(ex.getMessage().contains("DuplicateKey"));
        verify(mongoTemplate, times(1)).executeCommand(anyString());
    }

    @Test
    void shouldNotRetryTrackedUpsertWhenWriteErrorsContainsNon11000OrWriteConcernError() {
        String script = """
                [
                  {
                    "update": "Permission",
                    "updates": [
                      { "q": { "name": "v2_audit_log_export" }, "u": { "$set": { "status": "enable" } }, "upsert": true },
                      { "q": { "name": "v2_audit_log_view" }, "u": { "$set": { "status": "enable" } }, "upsert": true }
                    ]
                  }
                ]
                """;

        MongoTemplate mixedErrorsTemplate = mock(MongoTemplate.class);
        when(mixedErrorsTemplate.executeCommand(anyString()))
                .thenReturn(new Document("ok", 1.0d)
                        .append("writeErrors", List.of(
                                new Document("index", 0).append("code", 11000).append("codeName", "DuplicateKey").append("errmsg", "dup"),
                                new Document("index", 1).append("code", 121).append("codeName", "DocumentValidationFailure").append("errmsg", "invalid"))));
        RuntimeException mixedEx = assertThrows(RuntimeException.class, () -> newPatch(mixedErrorsTemplate, script).run());
        assertTrue(mixedEx.getMessage().contains("DocumentValidationFailure"));
        verify(mixedErrorsTemplate, times(1)).executeCommand(anyString());

        MongoTemplate writeConcernTemplate = mock(MongoTemplate.class);
        when(writeConcernTemplate.executeCommand(anyString()))
                .thenReturn(new Document("ok", 1.0d)
                        .append("writeErrors", List.of(
                                new Document("index", 0).append("code", 11000).append("codeName", "DuplicateKey").append("errmsg", "dup")))
                        .append("writeConcernError", new Document("code", 64).append("codeName", "WriteConcernFailed").append("errmsg", "wtimeout")));
        RuntimeException wcEx = assertThrows(RuntimeException.class, () -> newPatch(writeConcernTemplate, script).run());
        assertTrue(wcEx.getMessage().contains("writeErrors"));
        verify(writeConcernTemplate, times(1)).executeCommand(anyString());
    }

    @Test
    void shouldNotRetryUntrackedHistoricalUpdateOnDuplicateKey() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        when(mongoTemplate.executeCommand(anyString()))
                .thenReturn(new Document("ok", 1.0d)
                        .append("writeErrors", List.of(
                                new Document("index", 0).append("code", 11000).append("codeName", "DuplicateKey").append("errmsg", "legacy dup"))));

        String script = """
                [
                  {
                    "update": "Permission",
                    "updates": [
                      { "q": { "name": "v2_audit_log_export" }, "u": { "$set": { "status": "enable" } }, "upsert": true }
                    ]
                  }
                ]
                """;

        JsonFilePatch historicalPatch = new JsonFilePatch(
                new PatchType(AppType.DAAS, PatchTypeEnums.Script),
                PatchVersion.valueOf("4.25-1"),
                "4.25-1.json",
                script,
                Collections.emptyMap(),
                mongoTemplate
        );
        assertDoesNotThrow(historicalPatch::run);
        verify(mongoTemplate, times(1)).executeCommand(anyString());
    }

    private JsonFilePatch newPatch(MongoTemplate mongoTemplate, String script) {
        return new JsonFilePatch(
                new PatchType(AppType.DAAS, PatchTypeEnums.Script),
                PatchVersion.valueOf("4.25-4"),
                "4.25-4.json",
                script,
                Collections.emptyMap(),
                mongoTemplate
        );
    }

    @SuppressWarnings("unchecked")
    private void mockCollectionIndexes(MongoTemplate mongoTemplate, String collectionName, List<Document> indexDocs) {
        MongoCollection<Document> collection = mock(MongoCollection.class);
        ListIndexesIterable<Document> iterable = mock(ListIndexesIterable.class);
        when(mongoTemplate.getCollection(collectionName)).thenReturn(collection);
        when(collection.listIndexes()).thenReturn(iterable);
        when(iterable.iterator()).thenAnswer(invocation -> {
            MongoCursor<Document> cursor = mock(MongoCursor.class);
            var iterator = indexDocs.iterator();
            when(cursor.hasNext()).thenAnswer(i -> iterator.hasNext());
            when(cursor.next()).thenAnswer(i -> iterator.next());
            return cursor;
        });
    }
}
