package com.tapdata.tm.ds.service.impl;

import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.base.service.BaseService;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.task.dto.ImportModeEnum;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.CapabilityEnum;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.dto.BatchUpdateAgentSettingsRequest;
import com.tapdata.tm.ds.dto.ConnectionAgentCheckRequest;
import com.tapdata.tm.ds.dto.ConnectionAgentConflictReport;
import com.tapdata.tm.ds.dto.BatchUpdateAgentSettingsResponse;
import com.tapdata.tm.ds.dto.ConnectionStats;
import com.tapdata.tm.ds.dto.ConnectionWithName;
import com.tapdata.tm.ds.dto.UpdateTagsDto;
import com.tapdata.tm.ds.entity.DataSourceEntity;
import com.tapdata.tm.ds.repository.DataSourceRepository;
import com.tapdata.tm.ds.vo.SupportListVo;
import com.tapdata.tm.ds.vo.ValidateTableVo;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import jakarta.servlet.http.HttpServletResponse;
import lombok.Data;
import lombok.NonNull;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.multipart.MultipartFile;
import org.springframework.util.CollectionUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;

public abstract class DataSourceService extends BaseService<DataSourceConnectionDto, DataSourceEntity, ObjectId, DataSourceRepository> {
    public DataSourceService(@NonNull DataSourceRepository repository) {
        super(repository, DataSourceConnectionDto.class, DataSourceEntity.class);
    }

    public abstract DataSourceConnectionDto add(DataSourceConnectionDto connectionDto, UserDetail userDetail);

    public abstract DataSourceConnectionDto addWithSpecifiedId(DataSourceConnectionDto connectionDto, UserDetail userDetail);

    public abstract DataSourceConnectionDto update(UserDetail user, DataSourceConnectionDto updateDto, boolean changeLast);

    public abstract com.tapdata.tm.ds.dto.ConnectionTaskAgentResult updateConflictTaskAgents(
            com.tapdata.tm.ds.dto.ConnectionTaskAgentRequest request, UserDetail user);

    public abstract ConnectionAgentConflictReport checkConnectionAgentSettings(ConnectionAgentCheckRequest request, UserDetail user);

    public abstract BatchUpdateAgentSettingsResponse batchUpdateAgentSettings(
            BatchUpdateAgentSettingsRequest request,
            UserDetail userDetail
    );

    //返回oldName, 表示更换名称
    public abstract String updateCheck(UserDetail user, DataSourceConnectionDto updateDto);

    public abstract void generatePasswordTag(DataSourceConnectionDto updateDto, UserDetail user);

    public abstract void checkAccessNodeAvailable(String accessNodeType, List<String> accessNodeProcessIdList, UserDetail userDetail);

    public abstract void buildPdkRealName(List<DataSourceConnectionDto> connectionDto, UserDetail user);

    public abstract Page<DataSourceConnectionDto> list(Filter filter, boolean noSchema, UserDetail userDetail);

    public abstract DataSourceConnectionDto getById(ObjectId objectId, com.tapdata.tm.base.dto.Field fields, Boolean noSchema, UserDetail user);

    public abstract void buildDefinitionParam(List<DataSourceConnectionDto> items, UserDetail user);

    @Deprecated
    @Transactional
    public abstract void updateTag(UserDetail user, UpdateTagsDto updateTagsDto);

    public abstract DataSourceConnectionDto delete(UserDetail user, String id);

    public abstract DataSourceConnectionDto copy(UserDetail user, String id, String requestURI);

    public abstract DataSourceConnectionDto customQuery(ObjectId id, String tableName, Boolean schema, UserDetail user);

    public abstract void deleteTags(List<ObjectId> tags, UserDetail user);

    public abstract void sendTestConnection(DataSourceConnectionDto connectionDto, boolean updateSchema, Boolean submit, UserDetail user);

    public abstract void checkConn(DataSourceConnectionDto connectionDto, UserDetail user);

    public abstract long upsertByWhere(Where where, Document update, DataSourceConnectionDto connectionDto, UserDetail user);

    public abstract long refreshModel(Where where, Document update, DataSourceConnectionDto connectionDto, UserDetail user);

    public abstract long updatePartialSchema(String id, String loadFieldsStatus, Long lastUpdate, String fromSchemaVersion, String toSchemaVersion, String filters, UserDetail user);

    public abstract void loadSchema(UserDetail user, List<TapTable> tables, DataSourceConnectionDto oldConnectionDto, String expression, String databaseId, Boolean loadSchemaField,Boolean partLoad);

    public abstract void updateAfter(UserDetail user, DataSourceConnectionDto connectionDto, String oldName, Boolean submit);

    public abstract void updateAfter(UserDetail user, DataSourceConnectionDto connectionDto, Boolean submit);

    public abstract List<String> distinct(String field, UserDetail user);

    public abstract List<String> databaseType(UserDetail user);

    /**
     * @deprecated use {@link #validateTable(String, List, UserDetail)} to enforce tenant isolation
     */
    @Deprecated
    public abstract ValidateTableVo validateTable(String connectionId, List<String> tableList);

    public ValidateTableVo validateTable(String connectionId, List<String> tableList, UserDetail user) {
        throw new UnsupportedOperationException("validateTable with UserDetail must be implemented");
    }

    public abstract DataSourceConnectionDto findOne(Filter filter, UserDetail user, Boolean noSchema);

    public abstract List<DataSourceConnectionDto> findInfoByConnectionIdList(List<String> connectionIdList);

    public abstract List<DataSourceConnectionDto> findInfoByConnectionIdList(List<String> connectionIdList, UserDetail user, String... fields);

    public abstract Map<String, DataSourceConnectionDto> batchImport(List<DataSourceConnectionDto> connectionDtos, UserDetail user, boolean cover);

    public abstract Map<String, DataSourceConnectionDto> batchImport(List<DataSourceConnectionDto> connectionDtos, UserDetail user, com.tapdata.tm.commons.task.dto.ImportModeEnum importMode);

    public abstract List<DataSourceConnectionDto> listAll(Filter filter, UserDetail loginUser);

    public abstract List<String> findIdByName(String name);

    public abstract List<SupportListVo> supportList(UserDetail userDetail);

    public abstract List<DataSourceConnectionDto> findAllByIds(List<String> ids);

    public abstract void updateConnectionOptions(ObjectId id, ConnectionOptions options, UserDetail user);

    public abstract Long countTaskByConnectionId(String connectionId, UserDetail userDetail);

    public abstract Long countTaskByConnectionId(String connectionId, String syncType, UserDetail userDetail);

    public abstract List<TaskDto> findTaskByConnectionId(String connectionId, int limit, UserDetail userDetail);

    public abstract List<TaskDto> findTaskByConnectionId(String connectionId, int limit, String syncType, UserDetail userDetail);

    public abstract ConnectionStats stats(UserDetail userDetail);

    public abstract void loadPartTables(String connectionId, List<TapTable> tables, UserDetail user);

    public abstract void loadPartTablesByName(String connectionId, List<String> tables, UserDetail user);

    public abstract void batchEncryptConfig();

    public abstract DataSourceConnectionDto importEntity(DataSourceConnectionDto dto, UserDetail userDetail);

    public abstract List<TaskDto> findUsingDigginTaskByConnectionId(String connectionId, UserDetail user);

    public abstract Long countUsingDigginTaskByConnectionId(String connectionId, UserDetail user);

    public abstract DataSourceConnectionDto addConnection(DataSourceConnectionDto connectionDto, UserDetail userDetail);

    public abstract DataSourceConnectionDto findByIdByCheck(ObjectId id);

    public abstract DataSourceConnectionDto findById(ObjectId id, String... fields);

    public abstract Supplier<DataSourceConnectionDto> dataPermissionFindById(ObjectId id, com.tapdata.tm.base.dto.Field fields);

    public abstract void flushDatabaseMetadataInstanceLastUpdate(String loadFieldsStatus,String connectionId,Long lastUpdate,UserDetail user);

    public abstract List<Map<String, String>> getDatabaseTypes(UserDetail user);

    public abstract void startDatasourceCronMonitor();

    /**
     * 检测数据源能力
     *
     * @param connectionId 连接编号
     * @param capabilities 检查项
     * @return 不满足的项
     */
    public abstract Set<CapabilityEnum> checkCapabilities(String connectionId, Set<CapabilityEnum> capabilities);

    public abstract List<ConnectionWithName> findAllConnections(String serverId, UserDetail loginUser);

    @Data
    public static class Part {
        private String _id;
        private long count;
    }

    public abstract void batchLoadConnection(HttpServletResponse response, List<String> connectionIds, UserDetail user);


    public abstract void batchUpConnection(MultipartFile multipartFile, UserDetail user, ImportModeEnum importMode, List<String> tags);

}
