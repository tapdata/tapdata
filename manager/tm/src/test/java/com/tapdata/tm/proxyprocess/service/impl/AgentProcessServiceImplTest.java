package com.tapdata.tm.proxyprocess.service.impl;

import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.proxyprocess.constant.AgentProcessStatus;
import com.tapdata.tm.proxyprocess.dto.AgentProcessRegisterDto;
import com.tapdata.tm.proxyprocess.dto.AgentProcessRegisterResponseDto;
import com.tapdata.tm.proxyprocess.dto.AgentProcessStatusDto;
import com.tapdata.tm.proxyprocess.dto.AgentProcessQueryDto;
import com.tapdata.tm.proxyprocess.entity.AgentProcessEntity;
import com.tapdata.tm.proxyprocess.repository.AgentProcessRepository;
import com.tapdata.tm.proxyprocess.service.auth.AgentCredentialService;
import com.tapdata.tm.base.dto.Page;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.mongodb.core.query.Query;

import java.util.Date;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

class AgentProcessServiceImplTest {

    private static final ObjectId OWNER = new ObjectId();

    @Test
    void registerShouldCreateProcess() {
        AgentProcessRepository repository = mock(AgentProcessRepository.class);
        when(repository.findByAgentIdAndAgentType("agent-1", "Db2 for z cdc reader"))
                .thenReturn(Optional.empty());
        when(repository.saveAgentProcess(any(AgentProcessEntity.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));
        AgentProcessServiceImpl service = new AgentProcessServiceImpl(repository);

        AgentProcessRegisterDto request = registerRequest();
        AgentProcessRegisterResponseDto response = service.register(request, owner());

        assertEquals("agent-1", response.getAgentId());
        verify(repository).saveAgentProcess(argThat(entity ->
                "agent-1".equals(entity.getAgentId())
                        && "Db2 for z cdc reader".equals(entity.getAgentType())
                        && entity.getStatus() == null));
    }

    @Test
    void registerShouldKeepTheValidationErrorForANullRequest() {
        AgentProcessRepository repository = mock(AgentProcessRepository.class);
        AgentProcessServiceImpl service = new AgentProcessServiceImpl(repository);

        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> service.register(null, owner()));

        assertTrue(error.getMessage().contains("incomplete"));
        verify(repository, never()).saveAgentProcess(any(AgentProcessEntity.class));
    }

    @Test
    void registerWithSameAgentAndStartTimeShouldKeepTheRegistration() {
        AgentProcessRepository repository = mock(AgentProcessRepository.class);
        AgentProcessEntity existing = entity("agent-1");
        existing.setStartTime(1000L);
        when(repository.findByAgentIdAndAgentType("agent-1", "Db2 for z cdc reader"))
                .thenReturn(Optional.of(existing));
        when(repository.saveAgentProcess(any(AgentProcessEntity.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));
        AgentProcessServiceImpl service = new AgentProcessServiceImpl(repository);

        AgentProcessRegisterDto request = registerRequest();
        request.setStartTime(new Date(1000));

        AgentProcessRegisterResponseDto response = service.register(request, owner());

        assertEquals("agent-1", response.getAgentId());
        verify(repository).saveAgentProcess(existing);
    }

    @Test
    void registerWithNewStartTimeShouldClearOldRuntimeMetrics() {
        AgentProcessRepository repository = mock(AgentProcessRepository.class);
        AgentProcessEntity existing = entity("agent-1");
        existing.setStartTime(1000L);
        existing.setPid(11L);
        existing.setCpuUsage(20D);
        existing.setMemoryUsage(30D);
        when(repository.findByAgentIdAndAgentType("agent-1", "Db2 for z cdc reader"))
                .thenReturn(Optional.of(existing));
        when(repository.saveAgentProcess(any(AgentProcessEntity.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));
        AgentProcessServiceImpl service = new AgentProcessServiceImpl(repository);
        AgentProcessRegisterDto request = registerRequest();
        request.setStartTime(new Date(2000));

        AgentProcessRegisterResponseDto response = service.register(request, owner());

        assertNull(existing.getPid());
        assertNull(existing.getCpuUsage());
        assertNull(existing.getMemoryUsage());
    }

    @Test
    void statusReportShouldUpdateMetricsAndStatus() {
        AgentProcessRepository repository = mock(AgentProcessRepository.class);
        AgentProcessEntity existing = entity("agent-1");
        existing.setStartTime(1000L);
        existing.setUserId(OWNER.toHexString());
        when(repository.findByAgentIdAndStartTime("agent-1", 1000L)).thenReturn(Optional.of(existing));
        when(repository.saveAgentProcess(any(AgentProcessEntity.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));
        AgentProcessServiceImpl service = new AgentProcessServiceImpl(repository);

        AgentProcessStatusDto report = new AgentProcessStatusDto();
        report.setAgentId("agent-1");
        report.setStartTime(new Date(1000));
        report.setPid(1234L);
        report.setStatus(AgentProcessStatus.RUNNING);
        report.setStatusReportTime(new Date());
        report.setCpuUsage(12.5D);
        report.setMemoryUsage(34.5D);

        service.reportStatus(report);

        verify(repository).saveAgentProcess(argThat(entity ->
                AgentProcessStatus.RUNNING.equals(entity.getStatus())
                        && Long.valueOf(1234L).equals(entity.getPid())
                        && Double.valueOf(12.5D).equals(entity.getCpuUsage())
                        && Double.valueOf(34.5D).equals(entity.getMemoryUsage())
                        && entity.getStatusReportTime() != null));
    }

    @Test
    void statusShouldBecomeOfflineAfterFiveMinutesWithoutReport() {
        AgentProcessRepository repository = mock(AgentProcessRepository.class);
        AgentProcessEntity existing = entity("agent-1");
        existing.setStatus(AgentProcessStatus.RUNNING);
        existing.setStatusReportTime(System.currentTimeMillis() - 5 * 60 * 1000L - 1);
        AgentProcessServiceImpl service = new AgentProcessServiceImpl(repository);

        assertEquals(AgentProcessStatus.OFFLINE, service.effectiveStatus(existing));
    }

    @Test
    void failedStatusShouldRemainFailedWithItsErrorReason() {
        AgentProcessRepository repository = mock(AgentProcessRepository.class);
        AgentProcessServiceImpl service = new AgentProcessServiceImpl(repository);
        AgentProcessEntity existing = entity("agent-1");
        existing.setStatus(AgentProcessStatus.FAILED);
        existing.setErrorReason("CDC reader stopped");
        existing.setStatusReportTime(System.currentTimeMillis() - 10 * 60 * 1000L);

        assertEquals(AgentProcessStatus.FAILED, service.effectiveStatus(existing));
        assertEquals("CDC reader stopped", service.toDto(existing).getErrorReason());
    }


    @Test
    void statusReportShouldRejectUnknownStatus() {
        AgentProcessRepository repository = mock(AgentProcessRepository.class);
        AgentProcessEntity existing = entity("agent-1");
        existing.setStartTime(1000L);
        existing.setUserId(OWNER.toHexString());
        when(repository.findByAgentIdAndStartTime("agent-1", 1000L)).thenReturn(Optional.of(existing));
        AgentProcessServiceImpl service = new AgentProcessServiceImpl(repository);
        AgentProcessStatusDto report = new AgentProcessStatusDto();
        report.setAgentId("agent-1");
        report.setStartTime(new Date(1000));
        report.setPid(1L);
        report.setStatus("UNKNOWN");
        report.setStatusReportTime(new Date());

        assertThrows(IllegalArgumentException.class, () -> service.reportStatus(report));
    }

    @Test
    void registerStatusAndListShouldExposeCurrentStateWithoutToken() {
        AgentProcessRepository repository = mock(AgentProcessRepository.class);
        AgentProcessEntity[] persisted = new AgentProcessEntity[1];
        /* Empty before the registration, the saved record afterwards - the
         * report is matched by agent id like a real lookup would be. */
        when(repository.findByAgentIdAndAgentType("agent-1", "Db2 for z cdc reader"))
                .thenAnswer(invocation -> Optional.ofNullable(persisted[0]));
        when(repository.saveAgentProcess(any(AgentProcessEntity.class))).thenAnswer(invocation -> {
            persisted[0] = invocation.getArgument(0);
            persisted[0].setUserId(OWNER.toHexString());
            return persisted[0];
        });
        AgentProcessServiceImpl service = new AgentProcessServiceImpl(repository);

        AgentProcessRegisterResponseDto registration = service.register(registerRequest(), owner());
        when(repository.findByAgentIdAndStartTime("agent-1", persisted[0].getStartTime()))
                .thenReturn(Optional.of(persisted[0]));
        AgentProcessStatusDto report = new AgentProcessStatusDto();
        report.setAgentId("agent-1");
        report.setStartTime(new Date(persisted[0].getStartTime()));
        report.setPid(99L);
        report.setStatus(AgentProcessStatus.RUNNING);
        report.setStatusReportTime(new Date());
        service.reportStatus(report);
        when(repository.findAll(any(org.springframework.data.mongodb.core.query.Query.class)))
                .thenReturn(java.util.List.of(persisted[0]));

        AgentProcessQueryDto query = new AgentProcessQueryDto();
        Page<com.tapdata.tm.proxyprocess.dto.AgentProcessDto> page = service.list(query);

        assertEquals(1, page.getTotal());
        assertEquals(AgentProcessStatus.RUNNING, page.getItems().get(0).getStatus());
    }

    @Test
    void listShouldFilterTypeAndEffectiveStatusAndPageByRequestedOrder() {
        AgentProcessRepository repository = mock(AgentProcessRepository.class);
        AgentProcessEntity offline = entity("agent-offline");
        offline.setAgentName("z-name");
        offline.setAgentType("Db2 for z cdc reader");
        offline.setStatus(AgentProcessStatus.RUNNING);
        offline.setStatusReportTime(System.currentTimeMillis() - 6 * 60 * 1000L);
        AgentProcessEntity running = entity("agent-running");
        running.setAgentName("a-name");
        running.setAgentType("Db2 for z cdc reader");
        running.setStatus(AgentProcessStatus.RUNNING);
        running.setStatusReportTime(System.currentTimeMillis());
        when(repository.findAll(any(org.springframework.data.mongodb.core.query.Query.class)))
                .thenReturn(List.of(offline, running));
        AgentProcessServiceImpl service = new AgentProcessServiceImpl(repository);

        AgentProcessQueryDto query = new AgentProcessQueryDto();
        query.setAgentType("Db2 for z cdc reader");
        query.setStatus(AgentProcessStatus.OFFLINE);
        query.setSortBy("agentName");
        query.setSortOrder("ASC");
        query.setPage(1);
        query.setPageSize(10);

        Page<com.tapdata.tm.proxyprocess.dto.AgentProcessDto> result = service.list(query);

        assertEquals(1, result.getTotal());
        assertEquals("agent-offline", result.getItems().get(0).getAgentId());
        assertEquals(AgentProcessStatus.OFFLINE, result.getItems().get(0).getStatus());
    }

    @Test
    void listShouldAcceptALowercaseStatusFilter() {
        AgentProcessRepository repository = mock(AgentProcessRepository.class);
        AgentProcessEntity running = entity("agent-running");
        running.setStatus(AgentProcessStatus.RUNNING);
        running.setStatusReportTime(System.currentTimeMillis());
        when(repository.findAll(any(Query.class))).thenReturn(List.of(running));
        AgentProcessServiceImpl service = new AgentProcessServiceImpl(repository);
        AgentProcessQueryDto query = new AgentProcessQueryDto();
        query.setStatus("running");

        Page<com.tapdata.tm.proxyprocess.dto.AgentProcessDto> result = service.list(query);

        assertEquals(1, result.getTotal());
        assertEquals("agent-running", result.getItems().get(0).getAgentId());
    }

    @Test
    void listShouldFilterByProxyProcessId() {
        AgentProcessRepository repository = mock(AgentProcessRepository.class);
        String proxyProcessId = new ObjectId().toHexString();
        AgentProcessEntity target = entity("agent-target");
        target.setId(new ObjectId(proxyProcessId));
        when(repository.findAll(any(Query.class))).thenReturn(List.of(target));
        AgentProcessServiceImpl service = new AgentProcessServiceImpl(repository);

        AgentProcessQueryDto query = new AgentProcessQueryDto();
        query.setProxyProcessId(proxyProcessId);

        Page<com.tapdata.tm.proxyprocess.dto.AgentProcessDto> result = service.list(query);

        assertEquals(1, result.getTotal());
        assertEquals("agent-target", result.getItems().get(0).getAgentId());
        ArgumentCaptor<Query> queryCaptor = ArgumentCaptor.forClass(Query.class);
        verify(repository).findAll(queryCaptor.capture());
        assertEquals(new ObjectId(proxyProcessId), queryCaptor.getValue().getQueryObject().get("_id"));
    }

    @Test
    void listShouldAcceptAnUppercaseProxyProcessId() {
        AgentProcessRepository repository = mock(AgentProcessRepository.class);
        String proxyProcessId = new ObjectId().toHexString();
        AgentProcessEntity target = entity("agent-target");
        target.setId(new ObjectId(proxyProcessId));
        when(repository.findAll(any(Query.class))).thenReturn(List.of(target));
        AgentProcessServiceImpl service = new AgentProcessServiceImpl(repository);

        AgentProcessQueryDto query = new AgentProcessQueryDto();
        query.setProxyProcessId(proxyProcessId.toUpperCase());

        Page<com.tapdata.tm.proxyprocess.dto.AgentProcessDto> result = service.list(query);

        assertEquals(1, result.getTotal());
        assertEquals("agent-target", result.getItems().get(0).getAgentId());
    }

    @Test
    void deleteShouldRemoveProcessRegistration() {
        AgentProcessRepository repository = mock(AgentProcessRepository.class);
        String proxyProcessId = new ObjectId().toHexString();
        when(repository.deleteById(any(ObjectId.class))).thenReturn(true);
        AgentProcessServiceImpl service = new AgentProcessServiceImpl(repository);

        service.delete(proxyProcessId);

        verify(repository).deleteById(new ObjectId(proxyProcessId));
    }

    @Test
    void statusReportShouldRejectAReportFromAnotherProcessStartTime() {
        AgentProcessRepository repository = mock(AgentProcessRepository.class);
        AgentProcessEntity existing = entity("agent-1");
        existing.setStartTime(1000L);
        /* The old agent-id-only lookup would find this row; the start-time lookup must not. */
        when(repository.findByAgentId("agent-1")).thenReturn(Optional.of(existing));
        when(repository.findByAgentIdAndStartTime("agent-1", 2000L)).thenReturn(Optional.empty());
        AgentProcessServiceImpl service = new AgentProcessServiceImpl(repository);
        AgentProcessStatusDto report = statusReport();
        report.setStartTime(new Date(2000));

        assertThrows(IllegalArgumentException.class, () -> service.reportStatus(report));

        verify(repository, never()).saveAgentProcess(any(AgentProcessEntity.class));
    }

    @Test
    void statusReportShouldCanonicalizeTheStatus() {
        AgentProcessRepository repository = mock(AgentProcessRepository.class);
        AgentProcessEntity existing = entity("agent-1");
        existing.setStartTime(1000L);
        when(repository.findByAgentIdAndStartTime("agent-1", 1000L)).thenReturn(Optional.of(existing));
        AgentProcessServiceImpl service = new AgentProcessServiceImpl(repository);
        AgentProcessStatusDto report = statusReport();
        report.setStatus("running");

        service.reportStatus(report);

        assertEquals(AgentProcessStatus.RUNNING, existing.getStatus());
    }

    @Test
    void listShouldReturnAnEmptyPageInsteadOfOverflowingTheOffset() {
        AgentProcessRepository repository = mock(AgentProcessRepository.class);
        when(repository.findAll(any(org.springframework.data.mongodb.core.query.Query.class)))
                .thenReturn(List.of(entity("agent-1")));
        AgentProcessServiceImpl service = new AgentProcessServiceImpl(repository);
        AgentProcessQueryDto query = new AgentProcessQueryDto();
        query.setPage(3_000_000);
        query.setPageSize(1000);

        Page<com.tapdata.tm.proxyprocess.dto.AgentProcessDto> result = service.list(query);

        assertEquals(1, result.getTotal());
        assertTrue(result.getItems().isEmpty());
    }

    @Test
    void registerShouldOnlyReuseTheRowOfTheSameAgentType() {
        AgentProcessRepository repository = mock(AgentProcessRepository.class);
        AgentProcessEntity otherType = entity("agent-1");
        otherType.setAgentType("OracleLogParser");
        otherType.setStartTime(1000L);
        /* The old agent-id-only lookup would return the other type's row and rewrite it. */
        when(repository.findByAgentId("agent-1")).thenReturn(Optional.of(otherType));
        when(repository.findByAgentIdAndAgentType("agent-1", "Db2 for z cdc reader"))
                .thenReturn(Optional.empty());
        when(repository.saveAgentProcess(any(AgentProcessEntity.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));
        AgentProcessServiceImpl service = new AgentProcessServiceImpl(repository);

        service.register(registerRequest(), owner());

        verify(repository).saveAgentProcess(any(AgentProcessEntity.class));
        verify(repository, never()).saveAgentProcess(otherType);
    }

    private AgentProcessStatusDto statusReport() {
        AgentProcessStatusDto report = new AgentProcessStatusDto();
        report.setAgentId("agent-1");
        report.setStartTime(new Date(1000));
        report.setPid(1234L);
        report.setStatus(AgentProcessStatus.RUNNING);
        report.setStatusReportTime(new Date());
        return report;
    }

    private static UserDetail owner() {
        return new UserDetail(OWNER.toHexString(), OWNER.toHexString(),
                "reader-caller", "", List.of());
    }


    private AgentProcessRegisterDto registerRequest() {
        AgentProcessRegisterDto request = new AgentProcessRegisterDto();
        request.setAgentName("proxy-1");
        request.setAgentType("Db2 for z cdc reader");
        request.setAgentId("agent-1");
        request.setAdvertiseIp("10.0.0.1");
        request.setAdvertisePort(8080);
        request.setStartTime(new Date());
        return request;
    }

    private AgentProcessEntity entity(String agentId) {
        AgentProcessEntity entity = new AgentProcessEntity();
        entity.setAgentId(agentId);
        entity.setAgentType("Db2 for z cdc reader");
        return entity;
    }
}
