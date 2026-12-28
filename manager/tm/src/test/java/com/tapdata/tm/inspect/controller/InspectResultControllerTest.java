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
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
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

            Assertions.assertDoesNotThrow(() -> controller.findOne("{\"where\":{\"id\":\"" + resA + "\"}}"));

            BizException ex = Assertions.assertThrows(BizException.class,
                    () -> controller.findOne("{\"where\":{\"inspect_id\":\"" + inspectB + "\"}}"));
            Assertions.assertEquals("insufficient.permissions", ex.getErrorCode());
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

            BizException ex = Assertions.assertThrows(BizException.class,
                    () -> controller.updateById(pathVictimId.toHexString(), spoofBody));
            Assertions.assertEquals("insufficient.permissions", ex.getErrorCode());
            verify(inspectResultService, never()).save(any(InspectResultDto.class), any());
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

            Assertions.assertEquals(Set.of(inspectA1, inspectA2), Set.copyOf(permitted));
            ArgumentCaptor<Query> queryCaptor = ArgumentCaptor.forClass(Query.class);
            verify(inspectResultService).findAll(queryCaptor.capture());
            Assertions.assertEquals(1, queryCaptor.getValue().getFieldsObject().get("inspect_id"));
            Assertions.assertInstanceOf(Map.class, queryCaptor.getValue().getQueryObject().get("inspect_id"));
            Assertions.assertTrue(((Map<?, ?>) queryCaptor.getValue().getQueryObject().get("inspect_id")).containsKey("$in"));
        }
    }

    @Test
    void testUpdateByWhereAuthorizesMatchedTargetsAgainstHijackedBody() {
        String attackerInspectId = new ObjectId().toHexString();
        String victimInspectId = new ObjectId().toHexString();
        InspectResultDto victimDoc = new InspectResultDto();
        victimDoc.setId(new ObjectId());
        victimDoc.setInspect_id(victimInspectId);
        when(inspectResultService.findAll(any(Where.class), same(userDetail))).thenReturn(List.of(victimDoc));

        UpdateInspectResultParam param = new UpdateInspectResultParam();
        param.setInspect_id(attackerInspectId);
        param.setStatus("hijacked");

        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
            helper.when(() -> DataPermissionHelper.check(
                    same(userDetail), eq(DataPermissionMenuEnums.INSPECT_TACK), eq(DataPermissionActionEnums.Edit),
                    eq(DataPermissionDataTypeEnums.INSPECT), any(), any(Supplier.class), any(Supplier.class)))
                .thenAnswer(inv -> ((Supplier<?>) inv.getArgument(attackerInspectId.equals(inv.getArgument(4)) ? 5 : 6)).get());

            BizException ex = Assertions.assertThrows(BizException.class,
                    () -> controller.updateByWhere("{\"id\":\"" + victimDoc.getId().toHexString() + "\"}", param));
            Assertions.assertEquals("insufficient.permissions", ex.getErrorCode());
            verify(inspectResultService, never()).updateByWhere(any(Where.class), any(InspectResultDto.class), any());
        }
    }

    @Test
    void testFindOneWithoutIdOrInspectIdChecksMatchedResultViewPermission() {
        String inspectB = new ObjectId().toHexString();
        InspectResultDto dtoB = new InspectResultDto();
        dtoB.setId(new ObjectId());
        dtoB.setInspect_id(inspectB);
        when(inspectResultService.findOne(any(Filter.class), same(userDetail))).thenReturn(dtoB);

        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
            helper.when(() -> DataPermissionHelper.check(
                    same(userDetail), eq(DataPermissionMenuEnums.INSPECT_TACK), eq(DataPermissionActionEnums.View),
                    eq(DataPermissionDataTypeEnums.INSPECT), eq(inspectB), any(Supplier.class), any(Supplier.class)))
                .thenAnswer(inv -> ((Supplier<?>) inv.getArgument(6)).get());

            BizException ex = Assertions.assertThrows(BizException.class,
                    () -> controller.findOne("{\"where\":{\"status\":\"done\"}}"));
            Assertions.assertEquals("insufficient.permissions", ex.getErrorCode());
        }
    }

    @Test
    void testFindOneWithInspectIdInMapReturnsNullWhenNonePermitted() {
        String inspectB = new ObjectId().toHexString();
        InspectResultDto dtoB = new InspectResultDto();
        dtoB.setId(new ObjectId());
        dtoB.setInspect_id(inspectB);
        when(inspectResultService.findAll(any(Query.class))).thenReturn(List.of(dtoB));

        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
            helper.when(() -> DataPermissionHelper.check(
                    same(userDetail), eq(DataPermissionMenuEnums.INSPECT_TACK), eq(DataPermissionActionEnums.View),
                    eq(DataPermissionDataTypeEnums.INSPECT), eq(inspectB), any(Supplier.class), any(Supplier.class)))
                .thenAnswer(inv -> ((Supplier<?>) inv.getArgument(6)).get());

            Assertions.assertNull(controller.findOne("{\"where\":{\"inspect_id\":{\"$in\":[\"" + inspectB + "\"]}}}").getData());
            verify(inspectResultService, never()).findOne(any(Filter.class), any());
        }
    }

    @Test
    void testUpdateByWhereReturnsZeroWhenNoTargetsMatched() {
        when(inspectResultService.findAll(any(Where.class), same(userDetail))).thenReturn(List.of());
        UpdateInspectResultParam param = new UpdateInspectResultParam();
        param.setInspect_id(new ObjectId().toHexString());
        param.setStatus("done");

        Map<String, Long> data = controller.updateByWhere("{\"id\":\"" + new ObjectId().toHexString() + "\"}", param).getData();
        Assertions.assertEquals(0L, data.get("count"));
        verify(inspectResultService, never()).updateByWhere(any(Where.class), any(InspectResultDto.class), any());
    }

    @Test
    void testUpdateByWhereRejectsHijackedTargetInspectIdInBody() {
        String ownInspectId = new ObjectId().toHexString();
        String otherInspectId = new ObjectId().toHexString();
        InspectResultDto ownDoc = new InspectResultDto();
        ownDoc.setId(new ObjectId());
        ownDoc.setInspect_id(ownInspectId);
        when(inspectResultService.findAll(any(Where.class), same(userDetail))).thenReturn(List.of(ownDoc));

        UpdateInspectResultParam param = new UpdateInspectResultParam();
        param.setInspect_id(otherInspectId);
        param.setStatus("moved");

        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
            helper.when(() -> DataPermissionHelper.check(
                    same(userDetail), eq(DataPermissionMenuEnums.INSPECT_TACK), eq(DataPermissionActionEnums.Edit),
                    eq(DataPermissionDataTypeEnums.INSPECT), any(), any(Supplier.class), any(Supplier.class)))
                .thenAnswer(inv -> ((Supplier<?>) inv.getArgument(ownInspectId.equals(inv.getArgument(4)) ? 5 : 6)).get());

            BizException ex = Assertions.assertThrows(BizException.class,
                    () -> controller.updateByWhere("{\"id\":\"" + ownDoc.getId().toHexString() + "\"}", param));
            Assertions.assertEquals("insufficient.permissions", ex.getErrorCode());
            verify(inspectResultService, never()).updateByWhere(any(Where.class), any(InspectResultDto.class), any());
        }
    }

    @Test
    void testUpdateByWhereUsesBuildCriteriaFindAllWithOperatorsAndUserDetail() {
        String ownInspectId = new ObjectId().toHexString();
        ObjectId resultId = new ObjectId();
        InspectResultDto ownDoc = new InspectResultDto();
        ownDoc.setId(resultId);
        ownDoc.setInspect_id(ownInspectId);
        when(inspectResultService.findAll(any(Where.class), same(userDetail))).thenReturn(List.of(ownDoc));
        when(inspectResultService.updateByWhere(any(Where.class), any(InspectResultDto.class), same(userDetail))).thenReturn(1L);

        UpdateInspectResultParam param = new UpdateInspectResultParam();
        param.setStatus("done");
        String operatorWhere = "{\"_id\":{\"$oid\":\"" + resultId.toHexString() + "\"},\"status\":{\"$ne\":\"done\"}}";

        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
            helper.when(() -> DataPermissionHelper.check(
                    same(userDetail), eq(DataPermissionMenuEnums.INSPECT_TACK), eq(DataPermissionActionEnums.Edit),
                    eq(DataPermissionDataTypeEnums.INSPECT), eq(ownInspectId), any(Supplier.class), any(Supplier.class)))
                .thenAnswer(inv -> ((Supplier<?>) inv.getArgument(5)).get());

            Map<String, Long> data = controller.updateByWhere(operatorWhere, param).getData();
            Assertions.assertEquals(1L, data.get("count"));
            verify(inspectResultService, never()).findAll(any(Filter.class));
            ArgumentCaptor<Where> whereCaptor = ArgumentCaptor.forClass(Where.class);
            verify(inspectResultService).findAll(whereCaptor.capture(), same(userDetail));
            Assertions.assertInstanceOf(Map.class, whereCaptor.getValue().get("status"));
            Assertions.assertEquals("done", ((Map<?, ?>) whereCaptor.getValue().get("status")).get("$ne"));
            ArgumentCaptor<Where> updateWhereCaptor = ArgumentCaptor.forClass(Where.class);
            verify(inspectResultService).updateByWhere(updateWhereCaptor.capture(), any(InspectResultDto.class), same(userDetail));
            Assertions.assertInstanceOf(List.class, updateWhereCaptor.getValue().get("$and"));
            String scopedJson = updateWhereCaptor.getValue().get("$and").toString();
            Assertions.assertTrue(scopedJson.contains(resultId.toHexString()) && scopedJson.contains(ownInspectId) && scopedJson.contains("$ne"),
                    "最终写入条件必须绑定已授权结果 _id、inspect_id 以及原始条件: " + scopedJson);
        }
    }

    @Test
    void testFindPreservesSiblingOperatorsOnInspectIdMap() {
        String inspectA = new ObjectId().toHexString();
        InspectResultDto resA = new InspectResultDto();
        resA.setId(new ObjectId());
        resA.setInspect_id(inspectA);
        when(inspectResultService.findAll(any(Query.class))).thenReturn(List.of(resA));
        when(inspectResultService.find(any(), same(userDetail), eq(false)))
                .thenReturn(new com.tapdata.tm.base.dto.Page<>(0, List.of()));

        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
            helper.when(() -> DataPermissionHelper.check(
                    same(userDetail), eq(DataPermissionMenuEnums.INSPECT_TACK), eq(DataPermissionActionEnums.View),
                    eq(DataPermissionDataTypeEnums.INSPECT), eq(inspectA), any(Supplier.class), any(Supplier.class)))
                .thenAnswer(inv -> ((Supplier<?>) inv.getArgument(5)).get());

            String filterJson = "{\"where\":{\"inspect_id\":{\"$in\":[\"" + inspectA + "\"],\"$nin\":[\"" + inspectA + "\"]}}}";
            controller.find(filterJson, false);

            ArgumentCaptor<Query> candidateQueryCaptor = ArgumentCaptor.forClass(Query.class);
            verify(inspectResultService).findAll(candidateQueryCaptor.capture());
            String rawQuery = candidateQueryCaptor.getValue().getQueryObject().toJson();
            Assertions.assertTrue(rawQuery.contains("$nin"), "候选查询必须保留 $nin 等兄弟操作符: " + rawQuery);

            ArgumentCaptor<Filter> finalFilterCaptor = ArgumentCaptor.forClass(Filter.class);
            verify(inspectResultService).find(finalFilterCaptor.capture(), same(userDetail), eq(false));
            Where rewritten = finalFilterCaptor.getValue().getWhere();
            Assertions.assertNull(rewritten.get("inspect_id"), "复合条件应合并至 $and 而非覆盖原 inspect_id Map");
            Assertions.assertInstanceOf(List.class, rewritten.get("$and"));
            String andJson = rewritten.get("$and").toString();
            Assertions.assertTrue(andJson.contains("$nin") && andJson.contains("$in"),
                    "$and 中必须同时保留原兄弟条件与权限 $in 列表: " + andJson);
        }
    }
}
