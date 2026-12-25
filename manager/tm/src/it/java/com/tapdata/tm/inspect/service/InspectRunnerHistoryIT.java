package com.tapdata.tm.inspect.service;

import com.tapdata.tm.agent.service.AgentGroupService;
import com.tapdata.tm.cluster.dto.ClusterStateDto;
import com.tapdata.tm.cluster.dto.SystemInfo;
import com.tapdata.tm.cluster.service.ClusterStateService;
import com.tapdata.tm.worker.service.WorkerService;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.inspect.entity.InspectResultEntity;
import com.tapdata.tm.inspect.param.SaveInspectResultParam;
import com.tapdata.tm.inspect.repository.InspectResultRepository;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.HashMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.Mockito.*;

class InspectRunnerHistoryIT {
    @Test
    void persistsTheReportingAgentInsteadOfTheConfiguredPreference() throws Exception {
        assumeTrue("tm-enterprise".equals(System.getProperty("tm.test.implArtifactId")));
        InspectResultRepository repository = mock(InspectResultRepository.class);
        UserDetail owner = mock(UserDetail.class);
        when(repository.save(any(InspectResultEntity.class), eq(owner))).thenAnswer(inv -> inv.getArgument(0));
        InspectResultService results = (InspectResultService) Class.forName(
                "com.tapdata.tm.inspect.service.InspectResultServiceImpl")
                .getDeclaredConstructor(InspectResultRepository.class).newInstance(repository);
        ClusterStateService clusters = mock(ClusterStateService.class);
        ClusterStateDto state = new ClusterStateDto();
        SystemInfo system = mock(SystemInfo.class);
        when(system.getIp()).thenReturn("10.0.0.2");
        state.setSystemInfo(system);
        state.setAgentName("actual");
        when(clusters.findOne(any(Query.class))).thenReturn(state);
        ReflectionTestUtils.setField(results, "inspectAgentResolver", new InspectAgentResolverImpl(clusters, mock(WorkerService.class), mock(AgentGroupService.class)));

        SaveInspectResultParam report = new SaveInspectResultParam();
        HashMap<String, Object> inspect = new HashMap<>();
        inspect.put("preferredAgentId", "A");
        report.setInspect(inspect);
        report.setAgentId("B");
        report.setStatus("running");
        report.setStart(1700000000000L);
        report.setSpendMilli(100);
        report.setThreads("5");
        report.setJudgeAutomaticCheck(false);
        results.saveInspectResult(report, owner);

        ArgumentCaptor<Query> query = ArgumentCaptor.forClass(Query.class);
        verify(clusters).findOne(query.capture());
        assertEquals("B", query.getValue().getQueryObject().getString("systemInfo.process_id"));
        ArgumentCaptor<InspectResultEntity> saved = ArgumentCaptor.forClass(InspectResultEntity.class);
        verify(repository).save(saved.capture(), eq(owner));
        assertEquals("B", saved.getValue().getAgentId());
        assertEquals("actual", saved.getValue().getAgentName());
        assertEquals("10.0.0.2", saved.getValue().getAgentIp());
    }
}
