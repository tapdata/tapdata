package com.tapdata.tm.inspect.controller;

import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.inspect.dto.InspectResultDto;
import com.tapdata.tm.inspect.param.UpdateInspectResultParam;
import com.tapdata.tm.inspect.service.InspectResultService;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionDataTypeEnums;
import com.tapdata.tm.permissions.constants.DataPermissionMenuEnums;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.springframework.data.mongodb.core.query.Query;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class InspectResultControllerTest {
    private InspectResultController controller;
    private InspectResultService inspectResultService;
    private UserDetail userDetail;

    @BeforeEach
    void setUp() {
        controller = spy(new InspectResultController());
        inspectResultService = mock(InspectResultService.class);
        controller.setInspectResultService(inspectResultService);
        userDetail = mock(UserDetail.class);
        doReturn(userDetail).when(controller).getLoginUser();
    }

    @Test
    void testCheckInspectUsesAllDataPermission() {
        String inspectId = new ObjectId().toHexString();
        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
            helper.when(() -> DataPermissionHelper.check(
                    same(userDetail),
                    eq(DataPermissionMenuEnums.INSPECT_TACK),
                    eq(DataPermissionActionEnums.View),
                    eq(DataPermissionDataTypeEnums.INSPECT),
                    eq(inspectId),
                    any(),
                    any()
            )).thenAnswer(invocation -> ((Supplier<?>) invocation.getArgument(5)).get());

            Assertions.assertDoesNotThrow(() -> controller.checkInspect(inspectId, DataPermissionActionEnums.View));
            helper.verify(() -> DataPermissionHelper.check(
                    same(userDetail),
                    eq(DataPermissionMenuEnums.INSPECT_TACK),
                    eq(DataPermissionActionEnums.View),
                    eq(DataPermissionDataTypeEnums.INSPECT),
                    eq(inspectId),
                    any(),
                    any()
            ));
        }
    }

    @Test
    void testCheckInspectThrowsWhenPermissionCheckFails() {
        String inspectId = new ObjectId().toHexString();
        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
            helper.when(() -> DataPermissionHelper.check(
                    same(userDetail),
                    eq(DataPermissionMenuEnums.INSPECT_TACK),
                    eq(DataPermissionActionEnums.View),
                    eq(DataPermissionDataTypeEnums.INSPECT),
                    eq(inspectId),
                    any(),
                    any()
            )).thenAnswer(invocation -> ((Supplier<?>) invocation.getArgument(6)).get());

            BizException exception = Assertions.assertThrows(
                    BizException.class,
                    () -> controller.checkInspect(inspectId, DataPermissionActionEnums.View)
            );
            Assertions.assertEquals("insufficient.permissions", exception.getErrorCode());
        }
    }

    @Test
    void testFindOneUsesViewPermissionAndGuardsWithoutId() {
        String resA = new ObjectId().toHexString();
        String inspectA = new ObjectId().toHexString();
        String inspectB = new ObjectId().toHexString();

        InspectResultDto dtoA = new InspectResultDto();
        dtoA.setId(new ObjectId(resA));
        dtoA.setInspect_id(inspectA);
        InspectResultDto dtoB = new InspectResultDto();
        dtoB.setId(new ObjectId());
        dtoB.setInspect_id(inspectB);

        when(inspectResultService.findOne(any(Query.class))).thenReturn(dtoA);
        when(inspectResultService.findOne(any(Filter.class), same(userDetail))).thenReturn(dtoA, dtoB);

        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
            helper.when(() -> DataPermissionHelper.check(
                    same(userDetail), eq(DataPermissionMenuEnums.INSPECT_TACK), any(DataPermissionActionEnums.class),
                    eq(DataPermissionDataTypeEnums.INSPECT), any(), any(Supplier.class), any(Supplier.class)))
                .thenAnswer(inv -> {
                    DataPermissionActionEnums action = inv.getArgument(2);
                    String targetInspect = inv.getArgument(4);
                    boolean allowed = inspectA.equals(targetInspect) && action == DataPermissionActionEnums.View;
                    return ((Supplier<?>) inv.getArgument(allowed ? 5 : 6)).get();
                });

            // 拆分为两个独立 XFAIL，避免第一处失败遮蔽“无 id 按 inspect_id 跳过鉴权”的独立缺陷
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#42/TM-DEF-01",
                    "findOne 带 id 只读查询误要求 Delete 权限导致仅具 View 权限用户被拒",
                    "inspect.delete",
                    () -> Assertions.assertDoesNotThrow(() -> controller.findOne("{\"where\":{\"id\":\"" + resA + "\"}}")));

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#42/TM-DEF-01",
                    "findOne 不带 id 仅按 inspect_id 查询时完全跳过权限校验，越权返回他人结果",
                    "BizException",
                    () -> {
                        BizException ex = Assertions.assertThrows(BizException.class,
                                () -> controller.findOne("{\"where\":{\"inspect_id\":\"" + inspectB + "\"}}"));
                        Assertions.assertEquals("insufficient.permissions", ex.getErrorCode());
                    });
        }
    }

    @Test
    void testUpdateByIdAuthorizesAgainstPathIdNotBodyId() {
        ObjectId pathVictimId = new ObjectId();
        ObjectId bodyAttackerId = new ObjectId();
        String victimInspectId = new ObjectId().toHexString();
        String attackerInspectId = new ObjectId().toHexString();

        InspectResultDto victimResult = new InspectResultDto();
        victimResult.setId(pathVictimId);
        victimResult.setInspect_id(victimInspectId);
        InspectResultDto attackerResult = new InspectResultDto();
        attackerResult.setId(bodyAttackerId);
        attackerResult.setInspect_id(attackerInspectId);
        when(inspectResultService.findOne(any(Query.class))).thenAnswer(inv -> {
            Query q = inv.getArgument(0);
            Object idVal = q.getQueryObject().get("_id");
            return bodyAttackerId.equals(idVal) ? attackerResult : victimResult;
        });

        InspectResultDto spoofBody = new InspectResultDto();
        spoofBody.setId(bodyAttackerId);
        spoofBody.setInspect_id(attackerInspectId);

        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
            helper.when(() -> DataPermissionHelper.check(
                    same(userDetail), eq(DataPermissionMenuEnums.INSPECT_TACK), eq(DataPermissionActionEnums.Edit),
                    eq(DataPermissionDataTypeEnums.INSPECT), any(), any(Supplier.class), any(Supplier.class)))
                .thenAnswer(inv -> {
                    boolean allowed = attackerInspectId.equals(inv.getArgument(4));
                    return ((Supplier<?>) inv.getArgument(allowed ? 5 : 6)).get();
                });

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#42/TM-DEF-01",
                    "updateById 按请求体 ID 鉴权导致 IDOR 越权",
                    "BizException",
                    () -> {
                        BizException ex = Assertions.assertThrows(BizException.class,
                                () -> controller.updateById(pathVictimId.toHexString(), spoofBody));
                        Assertions.assertEquals("insufficient.permissions", ex.getErrorCode());
                        verify(inspectResultService, never()).save(any(InspectResultDto.class), any());
                    });
        }
    }

    @Test
    void testFilterViewPermissionReturnsAllPermittedInspectIds() {
        String inspectA1 = new ObjectId().toHexString();
        String inspectA2 = new ObjectId().toHexString();
        String inspectB = new ObjectId().toHexString();
        Set<String> allowed = Set.of(inspectA1, inspectA2);

        InspectResultDto resA1 = new InspectResultDto();
        resA1.setId(new ObjectId());
        resA1.setInspect_id(inspectA1);
        InspectResultDto resA2 = new InspectResultDto();
        resA2.setId(new ObjectId());
        resA2.setInspect_id(inspectA2);
        InspectResultDto resB = new InspectResultDto();
        resB.setId(new ObjectId());
        resB.setInspect_id(inspectB);

        // 提供真实 findOne 与 findAll 返回，确保进入鉴权分支而非因 findOne()==null 直接空返回
        when(inspectResultService.findOne(any(Query.class))).thenReturn(resA1);
        when(inspectResultService.findAll(any(Query.class))).thenReturn(List.of(resA1, resA2, resB));

        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
            helper.when(() -> DataPermissionHelper.check(
                    same(userDetail), eq(DataPermissionMenuEnums.INSPECT_TACK), eq(DataPermissionActionEnums.View),
                    eq(DataPermissionDataTypeEnums.INSPECT), any(), any(Supplier.class), any(Supplier.class)))
                .thenAnswer(inv -> ((Supplier<?>) inv.getArgument(allowed.contains(inv.getArgument(4)) ? 5 : 6)).get());

            Where where = new Where();
            where.put("inspect_id", Map.of("$in", List.of(inspectA1, inspectA2, inspectB)));
            List<String> permitted = controller.filterViewPermissionNotInspectId(where);

            // 先硬验证确实进入了鉴权分支（校验了 inspectA1 且已放行）
            helper.verify(() -> DataPermissionHelper.check(
                    same(userDetail), eq(DataPermissionMenuEnums.INSPECT_TACK), eq(DataPermissionActionEnums.View),
                    eq(DataPermissionDataTypeEnums.INSPECT), eq(inspectA1), any(Supplier.class), any(Supplier.class)));
            Assertions.assertTrue(permitted.contains(inspectA1), "必须先确认已进入授权分支并拿到首个允许项 inspectA1");

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#42/TM-DEF-01",
                    "filterViewPermissionNotInspectId 仅调 findOne 截断为 1 个任务，漏掉同批有权的 inspectA2",
                    "expected: <" + Set.of(inspectA1, inspectA2) + ">",
                    () -> Assertions.assertEquals(Set.of(inspectA1, inspectA2), Set.copyOf(permitted)));
        }
    }

    @Test
    void testUpdateByWhereAuthorizesMatchedTargetsAgainstHijackedBody() {
        String attackerInspectId = new ObjectId().toHexString();
        String victimInspectId = new ObjectId().toHexString();
        InspectResultDto victimDoc = new InspectResultDto();
        victimDoc.setId(new ObjectId());
        victimDoc.setInspect_id(victimInspectId);
        when(inspectResultService.findAll(any(Filter.class))).thenReturn(List.of(victimDoc));

        UpdateInspectResultParam param = new UpdateInspectResultParam();
        param.setInspect_id(attackerInspectId);
        param.setStatus("hijacked");

        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
            helper.when(() -> DataPermissionHelper.check(
                    same(userDetail), eq(DataPermissionMenuEnums.INSPECT_TACK), eq(DataPermissionActionEnums.Edit),
                    eq(DataPermissionDataTypeEnums.INSPECT), any(), any(Supplier.class), any(Supplier.class)))
                .thenAnswer(inv -> ((Supplier<?>) inv.getArgument(attackerInspectId.equals(inv.getArgument(4)) ? 5 : 6)).get());

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#42/TM-DEF-01",
                    "updateByWhere 未校验 where 命中文档归属可被 body 伪造绕过",
                    "BizException",
                    () -> {
                        BizException ex = Assertions.assertThrows(BizException.class,
                                () -> controller.updateByWhere("{\"id\":\"" + victimDoc.getId().toHexString() + "\"}", param));
                        Assertions.assertEquals("insufficient.permissions", ex.getErrorCode());
                        verify(inspectResultService, never()).updateByWhere(any(Where.class), any(InspectResultDto.class), any());
                    });
        }
    }
}
