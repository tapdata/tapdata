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

            // 带 id 只读查询应要求 View（绝不误要 Delete）；不带 id 按 inspect_id 查询也不可跳过鉴权
            ItAssertions.expectKnownDefect("tapdata/tapdata-baseit#42/TM-DEF-01", "findOne 误要 Delete 权限且无 id 时跳过鉴权", () -> {
                Assertions.assertDoesNotThrow(() -> controller.findOne("{\"where\":{\"id\":\"" + resA + "\"}}"));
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

            ItAssertions.expectKnownDefect("tapdata/tapdata-baseit#42/TM-DEF-01", "updateById 按请求体 ID 鉴权导致 IDOR 越权", () -> {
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

        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
            helper.when(() -> DataPermissionHelper.check(
                    same(userDetail), eq(DataPermissionMenuEnums.INSPECT_TACK), eq(DataPermissionActionEnums.View),
                    eq(DataPermissionDataTypeEnums.INSPECT), any(), any(Supplier.class), any(Supplier.class)))
                .thenAnswer(inv -> ((Supplier<?>) inv.getArgument(allowed.contains(inv.getArgument(4)) ? 5 : 6)).get());

            Where where = new Where();
            where.put("inspect_id", Map.of("$in", List.of(inspectA1, inspectA2, inspectB)));
            ItAssertions.expectKnownDefect("tapdata/tapdata-baseit#42/TM-DEF-01", "filterViewPermissionNotInspectId 只 findOne 截断为 1 个任务", () -> {
                List<String> permitted = controller.filterViewPermissionNotInspectId(where);
                Assertions.assertEquals(List.of(inspectA1, inspectA2), permitted);
            });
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

            ItAssertions.expectKnownDefect("tapdata/tapdata-baseit#42/TM-DEF-01", "updateByWhere 未校验 where 命中文档归属可被 body 伪造绕过", () -> {
                BizException ex = Assertions.assertThrows(BizException.class,
                        () -> controller.updateByWhere("{\"id\":\"" + victimDoc.getId().toHexString() + "\"}", param));
                Assertions.assertEquals("insufficient.permissions", ex.getErrorCode());
                verify(inspectResultService, never()).updateByWhere(any(Where.class), any(InspectResultDto.class), any());
            });
        }
    }
}
