package com.tapdata.tm.modules.service;

import com.alibaba.fastjson.JSON;
import com.mongodb.client.AggregateIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.tapdata.tm.Settings.entity.Settings;
import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.apiCalls.entity.ApiCallEntity;
import com.tapdata.tm.apiCalls.service.ApiCallService;
import com.tapdata.tm.apicallminutestats.dto.ApiCallMinuteStatsDto;
import com.tapdata.tm.apicallminutestats.service.ApiCallMinuteStatsService;
import com.tapdata.tm.apicallstats.dto.ApiCallStatsDto;
import com.tapdata.tm.apicallstats.service.ApiCallStatsService;
import com.tapdata.tm.application.dto.ApplicationDto;
import com.tapdata.tm.application.service.ApplicationService;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.schema.*;
import com.tapdata.tm.commons.schema.Tag;
import com.tapdata.tm.config.ApplicationConfig;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.service.impl.DataSourceDefinitionService;
import com.tapdata.tm.ds.service.impl.DataSourceService;
import com.tapdata.tm.file.service.FileService;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.modules.constant.ApiTypeEnum;
import com.tapdata.tm.modules.constant.ModuleStatusEnum;
import com.tapdata.tm.module.dto.ModulesDto;
import com.tapdata.tm.module.dto.ServingIndex;
import com.tapdata.tm.module.dto.ServingIndexField;
import com.tapdata.tm.modules.dto.ModulesPermissionsDto;
import com.tapdata.tm.modules.dto.ModulesTagsDto;
import com.tapdata.tm.module.dto.PathSetting;
import com.tapdata.tm.modules.entity.ModulesEntity;
import com.tapdata.tm.module.dto.Param;
import com.tapdata.tm.module.dto.TextEncryption;
import com.tapdata.tm.module.entity.Path;
import com.tapdata.tm.modules.param.ApiDetailParam;
import com.tapdata.tm.modules.param.UpdateEncryptionParam;
import com.tapdata.tm.modules.repository.ModulesRepository;
import com.tapdata.tm.modules.vo.*;
import com.tapdata.tm.system.api.dto.TextEncryptionRuleDto;
import com.tapdata.tm.system.api.service.TextEncryptionRuleService;
import com.tapdata.tm.utils.MessageUtil;
import com.tapdata.tm.utils.Lists;
import com.tapdata.tm.worker.dto.ApiServerStatus;
import com.tapdata.tm.worker.dto.ApiServerWorkerInfo;
import com.tapdata.tm.worker.dto.WorkerDto;
import com.tapdata.tm.worker.service.WorkerService;
import jakarta.servlet.http.HttpServletResponse;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.*;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.internal.verification.Times;
import org.springframework.data.mongodb.core.BulkOperations;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.*;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;
import static org.mockito.Mockito.never;

@DisplayName("Class ModulesService Test")
class ModulesServiceTest {
	TextEncryptionRuleService textEncryptionRuleService;
	ModulesService modulesService;
	ModulesRepository modulesRepository;

	DataSourceService dataSourceService;
	DataSourceDefinitionService dataSourceDefinitionService;
	ApplicationConfig config;
	WorkerService workerService;
	SettingsService settingsService;

	@BeforeEach
	void init() {
		textEncryptionRuleService = mock(TextEncryptionRuleService.class);
		config = mock(ApplicationConfig.class);
		when(config.getApiMaxWhereDeep()).thenReturn(10);
		modulesRepository = mock(ModulesRepository.class);
		modulesService = new ModulesService(modulesRepository);
		dataSourceService = mock(DataSourceService.class);
		dataSourceDefinitionService = mock(DataSourceDefinitionService.class);workerService = mock(WorkerService.class);
		workerService = mock(WorkerService.class);
		settingsService = mock(SettingsService.class);
		ReflectionTestUtils.setField(modulesService, "dataSourceService", dataSourceService);
		ReflectionTestUtils.setField(modulesService, "dataSourceDefinitionService", dataSourceDefinitionService);
		ReflectionTestUtils.setField(modulesService, "config", config);
		ReflectionTestUtils.setField(modulesService, "textEncryptionRuleService", textEncryptionRuleService);
		ReflectionTestUtils.setField(modulesService, "workerService", workerService);
		ReflectionTestUtils.setField(modulesService, "settingsService", settingsService);
	}

	@Nested
	class UpdatePermissionsTest {
		@Test
		void test_main() {
			ModulesPermissionsDto modulesPermissionsDto = new ModulesPermissionsDto();
			modulesPermissionsDto.setModuleId("test");
			modulesPermissionsDto.setAcl(Arrays.asList("admin"));
			modulesService.updatePermissions(modulesPermissionsDto, mock(UserDetail.class));
			verify(modulesRepository, times(1)).updateFirst(any(), any(), any());
		}

		@Test
		void test_aclIsNull() {
			ModulesPermissionsDto modulesPermissionsDto = new ModulesPermissionsDto();
			modulesPermissionsDto.setModuleId("test");
			assertThrows(BizException.class, () -> modulesService.updatePermissions(modulesPermissionsDto, mock(UserDetail.class)));
		}

	}

	@Nested
	class BatchUpdatePermissionsTest {
		@Test
		void test_batchUpdatePermissionsExclusive() {
			ModulesPermissionsDto permissionsDto = new ModulesPermissionsDto();
			permissionsDto.setModuleIds(Arrays.asList("module1", "module2"));
			permissionsDto.setAclName("admin");

			modulesService.updatePermissions(permissionsDto, mock(UserDetail.class));
			// 验证调用了两次 update：一次移除所有，一次添加指定
			verify(modulesRepository, times(2)).update(any(), any(), any());
		}

		@Test
		void test_singleModuleUpdate() {
			ModulesPermissionsDto permissionsDto = new ModulesPermissionsDto();
			permissionsDto.setModuleId("module1");
			permissionsDto.setAcl(Arrays.asList("admin", "user"));

			modulesService.updatePermissions(permissionsDto, mock(UserDetail.class));
			verify(modulesRepository, times(1)).updateFirst(any(), any(), any());
		}

		@Test
		void test_invalidParams() {
			ModulesPermissionsDto permissionsDto = new ModulesPermissionsDto();
			// 既没有设置单个模块参数，也没有设置批量参数

			assertThrows(BizException.class, () ->
					modulesService.updatePermissions(permissionsDto, mock(UserDetail.class)));
		}
	}

	@Nested
	class UpdateTagsTest {
		@Test
		void test_main() {
			ModulesTagsDto modulesTagsDto = new ModulesTagsDto();
			modulesTagsDto.setModuleId("test");
			modulesTagsDto.setListtags(Arrays.asList(new Tag("id", "app")));
			modulesService.updateTags(modulesTagsDto, mock(UserDetail.class));
			verify(modulesRepository, times(1)).updateFirst(any(), any(), any());
		}

		@Test
		void test_tagsIsNull() {
			ModulesTagsDto modulesTagsDto = new ModulesTagsDto();
			modulesTagsDto.setModuleId("test");
			assertThrows(BizException.class, () -> modulesService.updateTags(modulesTagsDto, mock(UserDetail.class)));
		}

	}

	@Nested
	class BeforeSaveTest {
		@Test
		void test_main() {
			ModulesDto modules = new ModulesDto();
			List<Path> paths = new ArrayList<>();
			Path path = new Path();
			List<Field> fields = new ArrayList<>();
			fields.add(new Field());
			fields.add(null);
			fields.add(null);
			path.setFields(fields);
			paths.add(path);
			modules.setPaths(paths);
			modulesService.beforeSave(modules, mock(UserDetail.class));
			Assertions.assertEquals(1, modules.getPaths().get(0).getFields().size());
		}

		@Test
		void test_paths_isNull() {
			ModulesDto modules = new ModulesDto();
			List<Path> paths = new ArrayList<>();
			modules.setPaths(paths);
			modulesService.beforeSave(modules, mock(UserDetail.class));
			Assertions.assertEquals(0, modules.getPaths().size());
		}

		@Test
		void test_paths_fields_isNull() {
			ModulesDto modules = new ModulesDto();
			List<Path> paths = new ArrayList<>();
			Path path = new Path();
			List<Field> fields = new ArrayList<>();
			path.setFields(fields);
			paths.add(path);
			modules.setPaths(paths);
			modulesService.beforeSave(modules, mock(UserDetail.class));
			Assertions.assertEquals(0, modules.getPaths().get(0).getFields().size());
		}
	}

	@Nested
	class DataPermissionFindByIdTest {
		@Test
		void test_fillFieldsAndDelegateFindById() {
			ModulesService spyService = spy(modulesService);
			ObjectId moduleId = new ObjectId();
			com.tapdata.tm.base.dto.Field field = new com.tapdata.tm.base.dto.Field();
			ModulesDto modulesDto = new ModulesDto();
			doReturn(modulesDto).when(spyService).findById(eq(moduleId), same(field));

			Supplier<ModulesDto> supplier = spyService.dataPermissionFindById(moduleId, field);

			assertSame(modulesDto, supplier.get());
			assertEquals(Boolean.TRUE, field.get(ModulesService.USER_ID));
			assertEquals(Boolean.TRUE, field.get(DataPermissionHelper.FIELD_NAME));
			verify(spyService).findById(eq(moduleId), same(field));
		}
	}

	@Nested
	class saveTest {
		private ModulesDto modulesDto;
		private UserDetail userDetail;

		@BeforeEach
		void beforeEach() {
			modulesService = spy(modulesService);
			modulesDto = mock(ModulesDto.class);
			userDetail = mock(UserDetail.class);
		}

		@Test
		@DisplayName("test save method when name existed")
		void test1() {
			String name = "test";
			when(modulesDto.getName()).thenReturn(name);
			doReturn(true).when(modulesService).nameExists(null, name);
			assertThrows(BizException.class, () -> modulesService.save(modulesDto, userDetail));
		}

		@Test
		@DisplayName("test save method when base path and version repeated")
		void testBasePathAndVersionRepeat() {
			modulesDto = new ModulesDto();
			modulesDto.setName("test");
			modulesDto.setBasePath("path");
			modulesDto.setApiVersion("v1");
			modulesDto.setPrefix("prefix");

			doReturn(false).when(modulesService).nameExists(null, "test");
			doReturn(1L).when(modulesService).count(any(Query.class));

			BizException exception = assertThrows(BizException.class, () -> modulesService.save(modulesDto, userDetail));

			assertEquals("Modules.BasePathAndVersion.Existed", exception.getErrorCode());
			assertArrayEquals(new Object[]{"v1/prefix/path"}, exception.getArgs());
		}

		@Test
		@DisplayName("test save method normal")
		void test2() {
			String name = "test";
			when(modulesDto.getName()).thenReturn(name);
			doReturn(false).when(modulesService).nameExists(null, name);
			doCallRealMethod().when(modulesService).save(modulesDto, userDetail);
			when(modulesRepository.save(any(), any())).thenReturn(mock(ModulesEntity.class));
			modulesService.save(modulesDto, userDetail);
			verify(modulesRepository).save(any(), any());
		}

		@Test
		@DisplayName("servingIndexes 必须落到持久化实体：DTO→Entity 属性拷贝不得丢字段（P2-1 存储链路）")
		void test_servingIndexes_survivesDtoToEntityCopy() throws Exception {
			// BaseService.convertToEntity 用 BeanUtils.copyProperties(dto, entity) 按属性名拷贝：
			// ModulesEntity 少一个同名属性 → 静默丢弃，现象是「保存成功但索引没了」（2026-07-31 实机验证所见）。
			java.beans.PropertyDescriptor pd =
					org.springframework.beans.BeanUtils.getPropertyDescriptor(ModulesEntity.class, "servingIndexes");
			assertNotNull(pd, "ModulesEntity 缺 servingIndexes 属性，DTO 上的索引不会被持久化");

			ModulesDto dto = new ModulesDto();
			dto.setServingIndexes(new ArrayList<>(Collections.singletonList(
					new ServingIndex("ix_a", true,
							new ArrayList<>(Collections.singletonList(new ServingIndexField("a", true)))))));
			ModulesEntity entity = new ModulesEntity();
			org.springframework.beans.BeanUtils.copyProperties(dto, entity);

			Object copied = pd.getReadMethod().invoke(entity);
			assertNotNull(copied, "拷贝后实体上的 servingIndexes 不应为 null");
			assertEquals(1, ((List<?>) copied).size());
		}

		@Test
		@DisplayName("save 归一化 servingIndexes：乱序入参保存后确定性有序 + 方向显式（P2-1，防索引静默丢失/漂移）")
		void test_save_normalizesServingIndexes() {
			modulesDto = new ModulesDto();
			modulesDto.setName("api-with-index");
			modulesDto.setServingIndexes(new ArrayList<>(Arrays.asList(
					new ServingIndex("ix_b", null, new ArrayList<>(Collections.singletonList(new ServingIndexField("b", null)))),
					new ServingIndex("ix_a", null, new ArrayList<>(Collections.singletonList(new ServingIndexField("a", false)))))));

			doReturn(false).when(modulesService).nameExists(null, "api-with-index");
			when(modulesRepository.save(any(), any())).thenReturn(mock(ModulesEntity.class));

			modulesService.save(modulesDto, userDetail);

			// 断言落在**持久化边界**（交给 repository 的实体），而不是入参 DTO：BaseService.save 在
			// repository.save 之后会 BeanUtils.copyProperties(entity, dto) 回拷，本用例的 repository 是
			// 全 null 的 mock 实体，回拷会把 DTO 上的值抹掉。要的是「存进去的那份是归一化的」。
			ArgumentCaptor<ModulesEntity> saved = ArgumentCaptor.forClass(ModulesEntity.class);
			verify(modulesRepository).save(saved.capture(), any());
			List<ServingIndex> out = saved.getValue().getServingIndexes();
			assertNotNull(out, "servingIndexes 必须随实体落库（ModulesEntity 需有同名属性）");
			assertEquals(2, out.size());
			// 签名 "a:-1" < "b:1" → ix_a 在前；方向规范：a(降序)→FALSE，b(null 升序)→显式 TRUE
			assertEquals("a", out.get(0).getFields().get(0).getField());
			assertEquals(Boolean.FALSE, out.get(0).getFields().get(0).getAsc());
			assertEquals("b", out.get(1).getFields().get(0).getField());
			assertEquals(Boolean.TRUE, out.get(1).getFields().get(0).getAsc());
		}
	}

	@Nested
	class updateModuleByIdTest {
		private UserDetail userDetail;

		@BeforeEach
		void beforeEach() {
			modulesService = spy(modulesService);
			doCallRealMethod().when(modulesService).checkModule(null);
			doCallRealMethod().when(modulesService).checkModule(any(ModulesDto.class));
			userDetail = mock(UserDetail.class);
		}

		@Test
		@DisplayName("test updateModuleById when base path and version repeated")
		void testBasePathAndVersionRepeat() {
			ObjectId moduleId = new ObjectId();
			ModulesDto modulesDto = new ModulesDto();
			modulesDto.setId(moduleId);
			modulesDto.setName("test");
			modulesDto.setBasePath("path");
			modulesDto.setApiVersion("v1");
			modulesDto.setPrefix("prefix");

			ModulesDto existedDto = new ModulesDto();
			existedDto.setId(moduleId);
			existedDto.setStatus(ModuleStatusEnum.PENDING.getValue());

			doReturn(existedDto).when(modulesService).findOne(any(Query.class), eq(userDetail));
			doReturn(false).when(modulesService).nameExists(moduleId, "test");
			doReturn(1L).when(modulesService).count(any(Query.class));

			BizException exception = assertThrows(BizException.class, () -> modulesService.updateModuleById(modulesDto, userDetail));

			assertEquals("Modules.BasePathAndVersion.Existed", exception.getErrorCode());
			assertArrayEquals(new Object[]{"v1/prefix/path"}, exception.getArgs());
		}

		@Test
		@DisplayName("updateModuleById 归一化 servingIndexes：编辑保存路径同样确定性有序 + 方向显式（P2-1，防编辑保存索引静默丢失）")
		void test_updateModuleById_normalizesServingIndexes() {
			ObjectId moduleId = new ObjectId();
			ModulesDto modulesDto = new ModulesDto();
			modulesDto.setId(moduleId);
			modulesDto.setName("api-edit");
			// checkoutInputParamIsValid 要求的非空字段（paths 留空以跳过参数校验循环）
			modulesDto.setDataSource("ds1");
			modulesDto.setTableName("orders");
			modulesDto.setApiType("defaultApi");
			modulesDto.setConnectionId("conn1");
			modulesDto.setConnectionType("source");
			modulesDto.setConnectionName("mongo-a");
			modulesDto.setServingIndexes(new ArrayList<>(Arrays.asList(
					new ServingIndex("ix_b", null, new ArrayList<>(Collections.singletonList(new ServingIndexField("b", null)))),
					new ServingIndex("ix_a", null, new ArrayList<>(Collections.singletonList(new ServingIndexField("a", false)))))));

			ModulesDto existedDto = new ModulesDto();
			existedDto.setId(moduleId);
			existedDto.setStatus(ModuleStatusEnum.PENDING.getValue());

			doReturn(existedDto).when(modulesService).findOne(any(Query.class), eq(userDetail));
			doReturn(false).when(modulesService).nameExists(any(), any());
			doReturn(0L).when(modulesService).count(any(Query.class));
			when(modulesRepository.filterToQuery(any())).thenReturn(new Query());
			when(modulesRepository.findOne(any(com.tapdata.tm.base.dto.Where.class), eq(userDetail)))
					.thenReturn(Optional.of(mock(ModulesEntity.class)));

			modulesService.updateModuleById(modulesDto, userDetail);

			List<ServingIndex> out = modulesDto.getServingIndexes();
			assertEquals(2, out.size());
			// 签名 "a:-1" < "b:1" → ix_a 在前；方向规范：a(降序)→FALSE，b(null 升序)→显式 TRUE
			assertEquals("a", out.get(0).getFields().get(0).getField());
			assertEquals(Boolean.FALSE, out.get(0).getFields().get(0).getAsc());
			assertEquals("b", out.get(1).getFields().get(0).getField());
			assertEquals(Boolean.TRUE, out.get(1).getFields().get(0).getAsc());
		}
	}

	@Nested
	@DisplayName("Method updateServingIndexes test（TAP-12057 · 索引 tab 与编辑态解绑，勾选即存）")
	class UpdateServingIndexesTest {
		private UserDetail userDetail;

		@BeforeEach
		void beforeEach() {
			userDetail = mock(UserDetail.class);
		}

		@Test
		@DisplayName("只 $set servingIndexes 一个字段——绝不连带改 status（否则收录索引会把已发布 API 撤下发布）")
		void test_onlySetsServingIndexes() {
			String moduleId = new ObjectId().toHexString();

			modulesService.updateServingIndexes(moduleId, new ArrayList<>(Collections.singletonList(
					new ServingIndex("ix_a", null, new ArrayList<>(Collections.singletonList(
							new ServingIndexField("a", true)))))), userDetail);

			ArgumentCaptor<Update> updateCaptor = ArgumentCaptor.forClass(Update.class);
			ArgumentCaptor<Query> queryCaptor = ArgumentCaptor.forClass(Query.class);
			verify(modulesRepository, times(1)).updateFirst(queryCaptor.capture(), updateCaptor.capture(), eq(userDetail));

			Document set = (Document) updateCaptor.getValue().getUpdateObject().get("$set");
			assertEquals(Collections.singleton("servingIndexes"), set.keySet(),
					"窄端点只允许写 servingIndexes：多写任何一个字段都可能悄悄改动 API 定义");
			assertEquals(moduleId, queryCaptor.getValue().getQueryObject().get("_id").toString());
		}

		@Test
		@DisplayName("写入前归一化：确定性排序 + 方向显式（与编辑保存路径同口径，ADR-0001 / P2-1）")
		void test_normalizesBeforeWrite() {
			modulesService.updateServingIndexes(new ObjectId().toHexString(), new ArrayList<>(Arrays.asList(
					new ServingIndex("ix_b", null, new ArrayList<>(Collections.singletonList(new ServingIndexField("b", null)))),
					new ServingIndex("ix_a", null, new ArrayList<>(Collections.singletonList(new ServingIndexField("a", false)))))),
					userDetail);

			ArgumentCaptor<Update> updateCaptor = ArgumentCaptor.forClass(Update.class);
			verify(modulesRepository, times(1)).updateFirst(any(Query.class), updateCaptor.capture(), eq(userDetail));

			@SuppressWarnings("unchecked")
			List<ServingIndex> written = (List<ServingIndex>) ((Document) updateCaptor.getValue()
					.getUpdateObject().get("$set")).get("servingIndexes");
			assertEquals(2, written.size());
			// 签名 "a:-1" < "b:1" → ix_a 在前；方向规范：a(降序)→FALSE，b(null 升序)→显式 TRUE
			assertEquals("a", written.get(0).getFields().get(0).getField());
			assertEquals(Boolean.FALSE, written.get(0).getFields().get(0).getAsc());
			assertEquals("b", written.get(1).getFields().get(0).getField());
			assertEquals(Boolean.TRUE, written.get(1).getFields().get(0).getAsc());
		}

		@Test
		@DisplayName("清空收录：空列表照写，不能被当成「没传」而跳过（否则最后一条索引取消勾选存不下去）")
		void test_emptyListIsWritten() {
			modulesService.updateServingIndexes(new ObjectId().toHexString(), new ArrayList<>(), userDetail);

			ArgumentCaptor<Update> updateCaptor = ArgumentCaptor.forClass(Update.class);
			verify(modulesRepository, times(1)).updateFirst(any(Query.class), updateCaptor.capture(), eq(userDetail));

			@SuppressWarnings("unchecked")
			List<ServingIndex> written = (List<ServingIndex>) ((Document) updateCaptor.getValue()
					.getUpdateObject().get("$set")).get("servingIndexes");
			assertNotNull(written);
			assertTrue(written.isEmpty());
		}

		@Test
		@DisplayName("id 为空 → BizException，不落任何写")
		void test_blankIdRejected() {
			assertThrows(BizException.class,
					() -> modulesService.updateServingIndexes("  ", new ArrayList<>(), userDetail));
			verify(modulesRepository, never()).updateFirst(any(Query.class), any(Update.class), any());
		}
	}

	@Nested
	@DisplayName("Method checkModule test")
	class CheckModuleTest {
		@Test
		void testDtoIsNullReturnDirectly() {
			ModulesService spyService = spy(modulesService);

			spyService.checkModule(null);

			verify(spyService, never()).isBasePathAndVersionRepeat(any(), any(), any(), any());
			verify(spyService, never()).nameExists(any(), any());
		}

		@Test
		void testBasePathAndVersionRepeatThrowBizException() {
			ModulesService spyService = spy(modulesService);
			doReturn(true).when(spyService).isBasePathAndVersionRepeat(any(), nullable(String.class), nullable(String.class), nullable(String.class));

			ModulesDto dto = new ModulesDto();
			dto.setId(new ObjectId());
			dto.setBasePath("path");
			dto.setApiVersion("v1");
			dto.setPrefix("prefix");

			try (MockedStatic<MessageUtil> messageUtilMockedStatic = mockStatic(MessageUtil.class)) {
				messageUtilMockedStatic.when(() -> MessageUtil.getMessage(anyString())).thenReturn("error");
				messageUtilMockedStatic.when(() -> MessageUtil.getMessage(anyString(), (Object[]) any())).thenReturn("error");

				BizException exception = assertThrows(BizException.class, () -> spyService.checkModule(dto));

				assertEquals(ModulesService.MODULES_BASE_PATH_AND_VERSION_EXISTED, exception.getErrorCode());
				assertArrayEquals(new Object[]{"v1/prefix/path"}, exception.getArgs());
				verify(spyService, never()).nameExists(any(), any());
			}
		}

		@Test
		void testNameExistsThrowBizException() {
			ModulesService spyService = spy(modulesService);
			doReturn(false).when(spyService).isBasePathAndVersionRepeat(any(), nullable(String.class), nullable(String.class), nullable(String.class));
			doReturn(true).when(spyService).nameExists(any(), anyString());

			ModulesDto dto = new ModulesDto();
			dto.setId(new ObjectId());
			dto.setName("test");

			try (MockedStatic<MessageUtil> messageUtilMockedStatic = mockStatic(MessageUtil.class)) {
				messageUtilMockedStatic.when(() -> MessageUtil.getMessage(anyString())).thenReturn("error");
				messageUtilMockedStatic.when(() -> MessageUtil.getMessage(anyString(), (Object[]) any())).thenReturn("error");

				BizException exception = assertThrows(BizException.class, () -> spyService.checkModule(dto));

				assertEquals("Modules.Name.Existed", exception.getErrorCode());
			}
		}

		@Test
		void testInputParamsValidThenPass() {
			ModulesService spyService = spy(modulesService);
			doReturn(false).when(spyService).isBasePathAndVersionRepeat(any(), nullable(String.class), nullable(String.class), nullable(String.class));
			doReturn(false).when(spyService).nameExists(any(), anyString());

			ModulesDto dto = new ModulesDto();
			dto.setId(new ObjectId());
			dto.setName("test");
			dto.setApiType(ApiTypeEnum.DEFAULT_API.getValue());
			dto.setDataSource("ds");
			dto.setTableName("table");
			dto.setConnectionId("connId");
			dto.setConnectionType("mongo");
			dto.setConnectionName("connName");
			dto.setPaths(null);

			spyService.checkModule(dto);

			verify(spyService).isBasePathAndVersionRepeat(any(), nullable(String.class), nullable(String.class), nullable(String.class));
			verify(spyService).nameExists(any(), anyString());
		}
	}

	@Nested
	class batchUpdateModuleByListTest {
		private List<ModulesDto> modulesDtos;
		private UserDetail userDetail;

		@Test
		void testBatchUpdateModuleByListNormal() {
			modulesService = spy(modulesService);
			modulesDtos = new ArrayList<>();
			ModulesDto modulesDto = mock(ModulesDto.class);
			modulesDtos.add(modulesDto);
			userDetail = mock(UserDetail.class);
			doReturn(modulesDto).when(modulesService).updateModuleById(modulesDto, userDetail);
			modulesService.batchUpdateModuleByList(modulesDtos, userDetail);
			verify(modulesService, new Times(1)).updateModuleById(modulesDto, userDetail);
		}
	}

	@Nested
	@DisplayName("Method preview test")
	class previewTest {
		@Test
		@DisplayName("test main process")
		void test1() {
			ApiCallStatsDto apiCallStatsDto = new ApiCallStatsDto() {{
				setCallTotalCount(200L);
				setTransferDataTotalBytes(200L);
				setCallAlarmTotalCount(8L);
				setResponseDataRowTotalCount(250L);
				setTotalResponseTime(60000L);
				setMaxResponseTime(2000L);
				setAlarmApiTotalCount(2L);
			}};
			ApiCallStatsService apiCallStatsService = mock(ApiCallStatsService.class);
			ReflectionTestUtils.setField(modulesService, "apiCallStatsService", apiCallStatsService);
			when(apiCallStatsService.aggregateByUserId(anyString())).thenAnswer(invocationOnMock -> {
				assertEquals("user1", invocationOnMock.getArgument(0));
				return apiCallStatsDto;
			});
			UserDetail userDetail = mock(UserDetail.class);
			when(userDetail.getUserId()).thenReturn("user1");
			when(userDetail.isRoot()).thenReturn(false);
			when(modulesService.count(any(Query.class))).thenAnswer(invocationOnMock -> {
				Query query = invocationOnMock.getArgument(0);
				assertEquals("{\"is_deleted\": {\"$ne\": true}, \"user_id\": \"user1\"}", query.getQueryObject().toJson());
				return 2L;
			});

			PreviewVo preview = modulesService.preview(userDetail);

			assertEquals(2L, preview.getTotalCount());
			assertEquals(200L, preview.getVisitTotalCount());
			assertEquals(8L, preview.getWarningVisitTotalCount());
			assertEquals(250L, preview.getVisitTotalLine());
			assertEquals(200L, preview.getTransmitTotal());
			assertEquals(2L, preview.getWarningApiCount());
		}

		@Test
		@DisplayName("test user detail is null")
		void test2() {
			PreviewVo preview = assertDoesNotThrow(() -> modulesService.preview(null));

			assertEquals(0L, preview.getTotalCount());
			assertEquals(0L, preview.getVisitTotalCount());
			assertEquals(0L, preview.getWarningVisitTotalCount());
			assertEquals(0L, preview.getVisitTotalLine());
			assertEquals(0L, preview.getTransmitTotal());
			assertEquals(0L, preview.getWarningApiCount());
		}

		@Test
		@DisplayName("test user id is null")
		void test3() {
			UserDetail userDetail = mock(UserDetail.class);
			PreviewVo preview = assertDoesNotThrow(() -> modulesService.preview(userDetail));

			assertEquals(0L, preview.getTotalCount());
			assertEquals(0L, preview.getVisitTotalCount());
			assertEquals(0L, preview.getWarningVisitTotalCount());
			assertEquals(0L, preview.getVisitTotalLine());
			assertEquals(0L, preview.getTransmitTotal());
			assertEquals(0L, preview.getWarningApiCount());
		}
	}

	@Nested
	@DisplayName("Method rankLists test")
	class rankListsTest {

		private ApiCallStatsService apiCallStatsService;

		@BeforeEach
		void setUp() {
			apiCallStatsService = mock(ApiCallStatsService.class);
			ReflectionTestUtils.setField(modulesService, "apiCallStatsService", apiCallStatsService);
			modulesService = spy(modulesService);
		}

		@Test
		@DisplayName("test main process with default where filter")
		void test1() {
			Filter filter = new Filter();
			filter.setLimit(2);
			filter.setSkip(5);
			UserDetail userDetail = mock(UserDetail.class);
			when(userDetail.getUserId()).thenReturn("user1");
			when(apiCallStatsService.count(any(Query.class))).thenAnswer(invocationOnMock -> {
				Query query = invocationOnMock.getArgument(0);
				assertEquals("{\"user_id\": \"user1\"}", query.getQueryObject().toJson());
				return 19L;
			});
			List<ModulesDto> modulesDtoList = new ArrayList<ModulesDto>() {{
				add(new ModulesDto() {{
					setId(new ObjectId());
					setName("module 1");
				}});
				add(new ModulesDto() {{
					setId(new ObjectId());
					setName("module 2");
				}});
			}};
			List<ApiCallStatsDto> apiCallStatsDtoList = new ArrayList<ApiCallStatsDto>() {{
				add(new ApiCallStatsDto() {{
					setModuleId(modulesDtoList.get(0).getId().toString());
					setAccessFailureRate(0.01D);
				}});
				add(new ApiCallStatsDto() {{
					setModuleId(modulesDtoList.get(1).getId().toString());
					setAccessFailureRate(0D);
				}});
			}};
			when(apiCallStatsService.findAll(any(Query.class))).thenAnswer(invocationOnMock -> {
				Query query = invocationOnMock.getArgument(0);
				assertEquals("{\"user_id\": \"user1\"}", query.getQueryObject().toJson());
				assertEquals("{\"accessFailureRate\": -1, \"createTime\": -1}", query.getSortObject().toJson());
				assertEquals("{\"accessFailureRate\": 1, \"moduleId\": 1}", query.getFieldsObject().toJson());
				assertEquals(2, query.getLimit());
				assertEquals(4, query.getSkip());
				return apiCallStatsDtoList;
			});
			doAnswer(invocationOnMock -> {
				Query query = invocationOnMock.getArgument(0);
				assertEquals("{\"id\": {\"$in\": [{\"$oid\": \"" + apiCallStatsDtoList.get(0).getModuleId() + "\"}, {\"$oid\": \"" + apiCallStatsDtoList.get(1).getModuleId() + "\"}]}}", query.getQueryObject().toJson());
				return modulesDtoList;
			}).when(modulesService).findAll(any(Query.class));

			RankListsVo rankListsVo = modulesService.rankLists(filter, userDetail);

			assertEquals(19L, rankListsVo.getTotal());
			assertEquals(2, rankListsVo.getItems().size());
			List<Map<String, Object>> items = rankListsVo.getItems();
			assertEquals(0.01D, items.get(0).get("module 1"));
			assertEquals(0D, items.get(1).get("module 2"));
		}

		@Test
		@DisplayName("test type is responseTime")
		void test2() {
			Filter filter = new Filter();
			filter.setLimit(2);
			filter.setSkip(5);
			filter.where("type", "responseTime");
			filter.setOrder("ASC");
			UserDetail userDetail = mock(UserDetail.class);
			when(userDetail.getUserId()).thenReturn("user1");
			when(apiCallStatsService.count(any(Query.class))).thenAnswer(invocationOnMock -> {
				Query query = invocationOnMock.getArgument(0);
				assertEquals("{\"user_id\": \"user1\"}", query.getQueryObject().toJson());
				return 19L;
			});
			List<ModulesDto> modulesDtoList = new ArrayList<ModulesDto>() {{
				add(new ModulesDto() {{
					setId(new ObjectId());
					setName("module 1");
				}});
				add(new ModulesDto() {{
					setId(new ObjectId());
					setName("module 2");
				}});
			}};
			List<ApiCallStatsDto> apiCallStatsDtoList = new ArrayList<ApiCallStatsDto>() {{
				add(new ApiCallStatsDto() {{
					setModuleId(modulesDtoList.get(0).getId().toString());
					setMaxResponseTime(2000L);
				}});
				add(new ApiCallStatsDto() {{
					setModuleId(modulesDtoList.get(1).getId().toString());
					setMaxResponseTime(1000L);
				}});
			}};
			when(apiCallStatsService.findAll(any(Query.class))).thenAnswer(invocationOnMock -> {
				Query query = invocationOnMock.getArgument(0);
				assertEquals("{\"user_id\": \"user1\"}", query.getQueryObject().toJson());
				assertEquals("{\"maxResponseTime\": 1, \"createTime\": -1}", query.getSortObject().toJson());
				assertEquals("{\"maxResponseTime\": 1, \"moduleId\": 1}", query.getFieldsObject().toJson());
				assertEquals(2, query.getLimit());
				assertEquals(4, query.getSkip());
				return apiCallStatsDtoList;
			});
			doAnswer(invocationOnMock -> {
				Query query = invocationOnMock.getArgument(0);
				assertEquals("{\"id\": {\"$in\": [{\"$oid\": \"" + apiCallStatsDtoList.get(0).getModuleId() + "\"}, {\"$oid\": \"" + apiCallStatsDtoList.get(1).getModuleId() + "\"}]}}", query.getQueryObject().toJson());
				return modulesDtoList;
			}).when(modulesService).findAll(any(Query.class));

			RankListsVo rankListsVo = modulesService.rankLists(filter, userDetail);

			assertEquals(19L, rankListsVo.getTotal());
			assertEquals(2, rankListsVo.getItems().size());
			List<Map<String, Object>> items = rankListsVo.getItems();
			assertEquals(2000L, items.get(0).get("module 1"));
			assertEquals(1000L, items.get(1).get("module 2"));
		}
	}

	@Nested
	@DisplayName("Method apiList test")
	class apiListTest {
		@Test
		@DisplayName("test main process")
		void test1() {
			Filter filter = new Filter();
			filter.setOrder("createTime DESC");
			UserDetail userDetail = mock(UserDetail.class);
			when(userDetail.getUserId()).thenReturn("user1");
			MongoCollection<Document> mongoCollection = mock(MongoCollection.class);
			MongoTemplate mongoTemplate = mock(MongoTemplate.class);
			when(mongoTemplate.getCollection("ApiCallStats")).thenReturn(mongoCollection);
			ModulesRepository repository = mock(ModulesRepository.class);
			when(repository.getMongoOperations()).thenReturn(mongoTemplate);
			ReflectionTestUtils.setField(modulesService, "repository", repository);
			MongoCursor<Document> mongoCursor = mock(MongoCursor.class);
			AggregateIterable<Document> aggregateIterable = mock(AggregateIterable.class);
			when(aggregateIterable.allowDiskUse(any(Boolean.class))).thenReturn(aggregateIterable);
			when(aggregateIterable.iterator()).thenReturn(mongoCursor);
			when(mongoCollection.aggregate(any(List.class))).thenAnswer(invocationOnMock -> {
				List<Document> pipeline = invocationOnMock.getArgument(0);
				assertEquals(5, pipeline.size());
				assertEquals("{\"$project\": {\"moduleId\": {\"$toObjectId\": \"$moduleId\"}, \"responseDataRowTotalCount\": 1, \"callTotalCount\": 1, \"transferDataTotalBytes\": 1, \"clientIds\": 1}}", pipeline.get(0).toJson());
				assertEquals("{\"$lookup\": {\"from\": \"Modules\", \"let\": {\"moduleId\": \"$moduleId\"}, \"pipeline\": [{\"$project\": {\"_id\": 1, \"name\": 1, \"status\": 1, \"user_id\": 1, \"createTime\": 1}}, {\"$match\": {\"$expr\": {\"$eq\": [\"$_id\", \"$$moduleId\"]}}}], \"as\": \"modules\"}}", pipeline.get(1).toJson());
				assertEquals("{\"$unwind\": {\"path\": \"$modules\"}}", pipeline.get(2).toJson());
				assertEquals("{\"$match\": {\"modules.user_id\": \"user1\"}}", pipeline.get(3).toJson());
				assertEquals("{\"$facet\": {\"total\": [{\"$group\": {\"_id\": null, \"total\": {\"$sum\": 1}}}], \"items\": [{\"$sort\": {\"modules.createTime\": -1}}, {\"$limit\": 20}]}}", pipeline.get(4).toJson());
				return aggregateIterable;
			});
			String json = "{\"total\": [{\"_id\": null, \"total\": 54}], \"items\": [{\"_id\": {\"$oid\": \"66d16f366d155a6f5d5b54a2\"}, \"callTotalCount\": 29008, \"clientIds\": [\"5c0e750b7a5cd42464a5099d\"], \"responseDataRowTotalCount\": 7617120, \"transferDataTotalBytes\": 161297942, \"moduleId\": {\"$oid\": \"65fcf4a7edf441365e98dff2\"}, \"modules\": {\"_id\": {\"$oid\": \"65fcf4a7edf441365e98dff2\"}, \"name\": \"POSS_IM_COMPANY\", \"status\": \"pending\", \"createTime\": {\"$date\": \"2024-03-22T03:01:59.379Z\"}, \"user_id\": \"62bc5008d4958d013d97c7a6\"}}, {\"_id\": {\"$oid\": \"66d16f366d155a6f5d5b54a1\"}, \"callTotalCount\": 20002, \"clientIds\": [\"5c0e750b7a5cd42464a5099d\"], \"responseDataRowTotalCount\": 2429040, \"transferDataTotalBytes\": 104957808, \"moduleId\": {\"$oid\": \"65fced81edf441365e98d9ad\"}, \"modules\": {\"_id\": {\"$oid\": \"65fced81edf441365e98d9ad\"}, \"name\": \"POSS_IV_STYLE_CATG\", \"status\": \"active\", \"createTime\": {\"$date\": \"2024-03-22T02:31:29.986Z\"}, \"user_id\": \"62bc5008d4958d013d97c7a6\"}}, {\"_id\": {\"$oid\": \"66d16f356d155a6f5d5b54a0\"}, \"callTotalCount\": 28001, \"clientIds\": [\"5c0e750b7a5cd42464a5099d\"], \"responseDataRowTotalCount\": 3604020, \"transferDataTotalBytes\": 124127362, \"moduleId\": {\"$oid\": \"65fc02faedf441365e97a697\"}, \"modules\": {\"_id\": {\"$oid\": \"65fc02faedf441365e97a697\"}, \"name\": \"MDM_catalogItem_changelog\", \"status\": \"active\", \"createTime\": {\"$date\": \"2024-03-21T09:50:50.036Z\"}, \"user_id\": \"62bc5008d4958d013d97c7a6\"}}, {\"_id\": {\"$oid\": \"66d16f356d155a6f5d5b549f\"}, \"callTotalCount\": 0, \"clientIds\": [], \"responseDataRowTotalCount\": 0, \"transferDataTotalBytes\": 0, \"moduleId\": {\"$oid\": \"65fbfa61edf441365e979cfd\"}, \"modules\": {\"_id\": {\"$oid\": \"65fbfa61edf441365e979cfd\"}, \"name\": \"MDM_model_changelog\", \"status\": \"active\", \"createTime\": {\"$date\": \"2024-03-21T09:14:09.967Z\"}, \"user_id\": \"62bc5008d4958d013d97c7a6\"}}, {\"_id\": {\"$oid\": \"66d16f356d155a6f5d5b549e\"}, \"callTotalCount\": 37001, \"clientIds\": [\"5c0e750b7a5cd42464a5099d\"], \"responseDataRowTotalCount\": 4973000, \"transferDataTotalBytes\": 194749360, \"moduleId\": {\"$oid\": \"65fbf59dedf441365e9790f6\"}, \"modules\": {\"_id\": {\"$oid\": \"65fbf59dedf441365e9790f6\"}, \"name\": \"NonStockModel_changelog\", \"status\": \"active\", \"createTime\": {\"$date\": \"2024-03-21T08:53:49.59Z\"}, \"user_id\": \"62bc5008d4958d013d97c7a6\"}}]}";
			Document aggregateReturn = Document.parse(json);
			when(mongoCursor.hasNext()).thenReturn(true);
			when(mongoCursor.next()).thenReturn(aggregateReturn);

			Page<ApiListVo> apiListVoPage = modulesService.apiList(filter, userDetail);

			assertEquals(54, apiListVoPage.getTotal());
			assertEquals(5, apiListVoPage.getItems().size());
		}

		@Test
		@DisplayName("client where _id/user_id cannot overwrite authorization $match stage")
		void testClientWhereCannotOverwriteAuthMatch() {
			ObjectId visibleId = new ObjectId();
			Filter filter = new Filter();
			com.tapdata.tm.base.dto.Where where = new com.tapdata.tm.base.dto.Where();
			where.put("_id", Map.of("$ne", "anything"));
			where.put("user_id", Map.of("$ne", "nobody"));
			where.put("clientId", "client-1");
			filter.setWhere(where);

			UserDetail userDetail = mock(UserDetail.class);
			when(userDetail.isRoot()).thenReturn(false);
			when(userDetail.getUserId()).thenReturn("user1");

			com.tapdata.tm.permissions.service.ObjectAccessGuard guard = mock(com.tapdata.tm.permissions.service.ObjectAccessGuard.class);
			when(guard.findAllVisibleModuleIds(userDetail)).thenReturn(List.of(visibleId.toHexString()));
			ReflectionTestUtils.setField(modulesService, "objectAccessGuard", guard);

			MongoCollection<Document> mongoCollection = mock(MongoCollection.class);
			MongoTemplate mongoTemplate = mock(MongoTemplate.class);
			when(mongoTemplate.getCollection("ApiCallStats")).thenReturn(mongoCollection);
			ModulesRepository repository = mock(ModulesRepository.class);
			when(repository.getMongoOperations()).thenReturn(mongoTemplate);
			ReflectionTestUtils.setField(modulesService, "repository", repository);
			MongoCursor<Document> mongoCursor = mock(MongoCursor.class);
			when(mongoCursor.hasNext()).thenReturn(false);
			AggregateIterable<Document> aggregateIterable = mock(AggregateIterable.class);
			when(aggregateIterable.allowDiskUse(any(Boolean.class))).thenReturn(aggregateIterable);
			when(aggregateIterable.iterator()).thenReturn(mongoCursor);

			@SuppressWarnings("unchecked")
			ArgumentCaptor<List<Document>> pipelineCaptor = ArgumentCaptor.forClass(List.class);
			when(mongoCollection.aggregate(pipelineCaptor.capture())).thenReturn(aggregateIterable);

			modulesService.apiList(filter, userDetail);

			List<Document> pipeline = pipelineCaptor.getValue();
			assertEquals(6, pipeline.size());
			Document authMatchStage = pipeline.get(3).get("$match", Document.class);
			assertNotNull(authMatchStage);
			assertEquals(new Document("$in", List.of(visibleId)), authMatchStage.get("modules._id"));
			assertFalse(authMatchStage.containsKey("modules.user_id"));

			Document clientMatchStage = pipeline.get(4).get("$match", Document.class);
			assertNotNull(clientMatchStage);
			assertEquals(Map.of("$ne", "anything"), clientMatchStage.get("modules._id"));
			assertEquals(Map.of("$ne", "nobody"), clientMatchStage.get("modules.user_id"));
			assertEquals("client-1", clientMatchStage.get("clientIds"));
		}
	}

	@Nested
	@DisplayName("Method apiDetail test")
	class apiDetailTest {

		private ApiCallStatsService apiCallStatsService;
		private ApiCallService apiCallService;
		private ApplicationService applicationService;
		private ApiCallMinuteStatsService apiCallMinuteStatsService;

		@BeforeEach
		void setUp() {
			apiCallStatsService = mock(ApiCallStatsService.class);
			ReflectionTestUtils.setField(modulesService, "apiCallStatsService", apiCallStatsService);
			apiCallService = mock(ApiCallService.class);
			ReflectionTestUtils.setField(modulesService, "apiCallService", apiCallService);
			applicationService = mock(ApplicationService.class);
			ReflectionTestUtils.setField(modulesService, "applicationService", applicationService);
			apiCallMinuteStatsService = mock(ApiCallMinuteStatsService.class);
			ReflectionTestUtils.setField(modulesService, "apiCallMinuteStatsService", apiCallMinuteStatsService);
		}

		@Test
		@DisplayName("test main process")
		void test1() {
			ApiDetailParam apiDetailParam = new ApiDetailParam();
			apiDetailParam.setId("1");
			apiDetailParam.setGuanluary(5);
			apiDetailParam.setType("latency");
			ApiCallStatsDto apiCallStatsDto = new ApiCallStatsDto() {{
				setClientIds(new HashSet<String>() {{
					add(new ObjectId().toString());
				}});
				setTransferDataTotalBytes(1000L);
				setTotalResponseTime(10L);
			}};
			when(apiCallStatsService.findOne(any(Query.class))).thenAnswer(invocationOnMock -> {
				Query query = invocationOnMock.getArgument(0);
				assertEquals("{\"moduleId\": \"1\"}", query.getQueryObject().toJson());
				return apiCallStatsDto;
			});
			ApiCallEntity apiCallEntity = new ApiCallEntity() {{
				setResRows(100L);
				setLatency(1000L);
			}};
			when(apiCallService.findOne(any(Query.class))).thenAnswer(invocationOnMock -> {
				Query query = invocationOnMock.getArgument(0);
				assertEquals("{\"allPathId\": \"1\"}", query.getQueryObject().toJson());
				assertEquals("{\"res_rows\": 1, \"latency\": 1}", query.getFieldsObject().toJson());
				assertEquals("{\"_id\": -1}", query.getSortObject().toJson());
				assertEquals(1, query.getLimit());
				return apiCallEntity;
			});
			List<ApplicationDto> applicationDtoList = new ArrayList<>();
			applicationDtoList.add(new ApplicationDto() {{
				setId(new ObjectId(apiCallStatsDto.getClientIds().iterator().next()));
				setName("app");
			}});
			when(applicationService.findAll(any(Query.class))).thenAnswer(invocationOnMock -> {
				Query query = invocationOnMock.getArgument(0);
				assertEquals("{\"id\": {\"$in\": [\"" + apiCallStatsDto.getClientIds().iterator().next() + "\"]}}", query.getQueryObject().toJson());
				assertEquals("{\"name\": 1, \"id\": 1}", query.getFieldsObject().toJson());
				return applicationDtoList;
			});
			List<ApiCallMinuteStatsDto> apiCallMinuteStatsDtoList = new ArrayList<>();
			apiCallMinuteStatsDtoList.add(new ApiCallMinuteStatsDto() {{
				setApiCallTime(Date.from(ZonedDateTime.now(ZoneId.systemDefault()).minusMinutes(1).withSecond(0).withNano(0).toInstant()));
				setTotalResponseTime(1000L);
			}});
			when(apiCallMinuteStatsService.findAll(any(Query.class))).thenReturn(apiCallMinuteStatsDtoList);

			ApiDetailVo apiDetailVo = modulesService.apiDetail(apiDetailParam);
			assertEquals(5, apiDetailVo.getTime().size());
			assertEquals(5, apiDetailVo.getValue().size());
			assertEquals(1000L, apiDetailVo.getValue().get(4));
			assertEquals(10D, apiDetailVo.getResponseTime());
			assertEquals(1000L, apiDetailVo.getTimeConsuming());
			assertEquals(100000D, apiDetailVo.getSpeed());
		}
	}

	@Nested
	@DisplayName("Method pickValue test")
	class pickValueTest {

		private ApiCallMinuteStatsDto apiCallMinuteStatsDto;

		@BeforeEach
		void setUp() {
			apiCallMinuteStatsDto = new ApiCallMinuteStatsDto() {{
				setTotalResponseTime(1L);
				setResponseDataRowTotalCount(2L);
				setResponseTimePerRow(3D);
				setTransferBytePerSecond(4D);
			}};
		}

		@Test
		@DisplayName("type is latency")
		void test1() {
			ApiDetailParam apiDetailParam = new ApiDetailParam();
			apiDetailParam.setType("latency");
			assertEquals(1L, modulesService.pickValue(apiDetailParam, apiCallMinuteStatsDto));
		}

		@Test
		@DisplayName("type is visitTotalLine")
		void test2() {
			ApiDetailParam apiDetailParam = new ApiDetailParam();
			apiDetailParam.setType("visitTotalLine");
			assertEquals(2L, modulesService.pickValue(apiDetailParam, apiCallMinuteStatsDto));
		}

		@Test
		@DisplayName("type is responseTime")
		void test3() {
			ApiDetailParam apiDetailParam = new ApiDetailParam();
			apiDetailParam.setType("responseTime");
			assertEquals(3D, modulesService.pickValue(apiDetailParam, apiCallMinuteStatsDto));
		}

		@Test
		@DisplayName("type is speed")
		void test4() {
			ApiDetailParam apiDetailParam = new ApiDetailParam();
			apiDetailParam.setType("speed");
			assertEquals(4D, modulesService.pickValue(apiDetailParam, apiCallMinuteStatsDto));
		}

		@Test
		@DisplayName("type is other")
		void test5() {
			ApiDetailParam apiDetailParam = new ApiDetailParam();
			apiDetailParam.setType("other");
			assertEquals(0, modulesService.pickValue(apiDetailParam, apiCallMinuteStatsDto));
		}
	}

	@Nested
	class apiDefinitionTest {
		UserDetail userDetail;

		@BeforeEach
		void beforeEach() {
			userDetail = mock(UserDetail.class);
		}

		@Test
		void testApiDefinitionNormal() {
			Settings settings = mock(Settings.class);
			when(settings.getId()).thenReturn("cluster");
			when(settingsService.getByKey("cluster")).thenReturn(settings);
			modulesService = spy(modulesService);
			MongoTemplate mongoOperations = mock(MongoTemplate.class);
			ReflectionTestUtils.setField(modulesService, "mongoOperations", mongoOperations);
			ObjectId connectionId = new ObjectId();
			List<ModulesDto> apis = new ArrayList<>();
			ModulesDto modulesDto = new ModulesDto();
			modulesDto.setId(new ObjectId());
			modulesDto.setConnection(connectionId);
			apis.add(modulesDto);
			doNothing().when(modulesService).textEncryptionRule(any(ApiDefinitionVo.class));
			doReturn(apis).when(modulesService).findAllActiveApi(ModuleStatusEnum.ACTIVE);
			doReturn(apis).when(modulesService).findAllActiveApi(ModuleStatusEnum.PENDING);
			List<DataSourceConnectionDto> dataSourceConnectionDtoList = new ArrayList<>();
			DataSourceConnectionDto dataSourceConnectionDto = new DataSourceConnectionDto();
			dataSourceConnectionDto.setId(connectionId);
			Map<String, Object> config = new HashMap<>();
			config.put("isUri", true);
			config.put("ssl", true);
			config.put("uri", "mongodb://root:test123@mongo-ssl.internal.tapdata.io:27018/test?authSource=admin&ssl=true");
			config.put("sslKey", "----test key----");
			config.put("sslValidate", true);
			config.put("sslCA", "----test ca----");
			config.put("_connectionType", "source_and_target");
			config.put("id", "677648e54a46a10e04af5446");
			dataSourceConnectionDto.setConfig(config);
			dataSourceConnectionDto.setDatabase_type("MongoDB");
			dataSourceConnectionDtoList.add(dataSourceConnectionDto);
			when(dataSourceService.findAll(any(Query.class))).thenReturn(dataSourceConnectionDtoList);
			DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
			definitionDto.setType("MongoDB");
			LinkedHashMap<String, Object> properties = new LinkedHashMap<>();
			LinkedHashMap<String, Object> connection = new LinkedHashMap<>();
			LinkedHashMap<String, Object> prop = new LinkedHashMap<>();
			LinkedHashMap<Object, Object> optional = new LinkedHashMap<>();
			optional.put("type", "void");
			LinkedHashMap<Object, Object> value = new LinkedHashMap<>();
			LinkedHashMap<Object, Object> value1 = new LinkedHashMap<>();
			value1.put("type", "boolean");
			value1.put("apiServerKey", "ssl");
			value.put("ssl", value1);
			LinkedHashMap<Object, Object> value2 = new LinkedHashMap<>();
			value2.put("type", "string");
			value2.put("apiServerKey", "sslKey");
			value.put("sslKey", value2);
			LinkedHashMap<Object, Object> value3 = new LinkedHashMap<>();
			value3.put("type", "string");
			value3.put("apiServerKey", "sslPass");
			value.put("sslPass", value3);
			LinkedHashMap<Object, Object> value4 = new LinkedHashMap<>();
			value4.put("type", "boolean");
			value4.put("apiServerKey", "sslValidate");
			value.put("sslValidate", value4);
			LinkedHashMap<Object, Object> value5 = new LinkedHashMap<>();
			value5.put("type", "string");
			value5.put("apiServerKey", "sslCA");
			value.put("sslCA", value5);
			LinkedHashMap<Object, Object> value6 = new LinkedHashMap<>();
			value6.put("type", "object");
			value6.put("apiServerKey", "sslCA");
			value.put("sslCA", value6);
			optional.put("properties", value);
			prop.put("OPTIONAL_FIELDS", optional);
			connection.put("type", "object");
			connection.put("properties", prop);
			properties.put("connection", connection);
			definitionDto.setProperties(properties);
			List<DataSourceDefinitionDto> definitionDtoList = new ArrayList<>();
			definitionDtoList.add(definitionDto);
			when(dataSourceDefinitionService.findAllDto(any(Query.class), eq(userDetail))).thenReturn(definitionDtoList);
			ApiDefinitionVo actual = modulesService.apiDefinition(userDetail);
			assertEquals(1, actual.getConnections().size());
			assertTrue(actual.getConnections().get(0).getSsl());
			assertEquals("----test ca----", actual.getConnections().get(0).getSslCA());
		}

		@Test
		void testApiDefinitionSimple() {
			Settings settings = mock(Settings.class);
			when(settings.getId()).thenReturn("cluster");
			when(settingsService.getByKey("cluster")).thenReturn(settings);
			modulesService = spy(modulesService);
			MongoTemplate mongoOperations = mock(MongoTemplate.class);
			when(mongoOperations.bulkOps(BulkOperations.BulkMode.ORDERED, ModulesEntity.class)).thenReturn(mock(BulkOperations.class));
			ReflectionTestUtils.setField(modulesService, "mongoOperations", mongoOperations);
			ObjectId connectionId = new ObjectId();
			List<ModulesDto> apis = new ArrayList<>();
			ModulesDto modulesDto = new ModulesDto();
			modulesDto.setId(new ObjectId());
			modulesDto.setConnection(connectionId);
			apis.add(modulesDto);
			doNothing().when(modulesService).textEncryptionRule(any(ApiDefinitionVo.class));
			doReturn(apis).when(modulesService).findAllActiveApi(ModuleStatusEnum.ACTIVE);
			doReturn(apis).when(modulesService).findAllActiveApi(ModuleStatusEnum.PENDING);
			List<DataSourceConnectionDto> dataSourceConnectionDtoList = new ArrayList<>();
			DataSourceConnectionDto dataSourceConnectionDto = new DataSourceConnectionDto();
			dataSourceConnectionDto.setId(connectionId);
			Map<String, Object> config = new HashMap<>();
			config.put("isUri", true);
			config.put("user", "root");
			config.put("password", "123456");
			config.put("host", "127.0.0.1:27017");
			config.put("database", "test");
			config.put("ssl", false);
			config.put("uri", "mongodb://localhost:27017/test");
			config.put("_connectionType", "source_and_target");
			config.put("id", "677648e54a46a10e04af5446");
			dataSourceConnectionDto.setConfig(config);
			dataSourceConnectionDto.setDatabase_type("MongoDB");
			dataSourceConnectionDtoList.add(dataSourceConnectionDto);
			when(dataSourceService.findAll(any(Query.class))).thenReturn(dataSourceConnectionDtoList);
			DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
			definitionDto.setType("MongoDB");
			LinkedHashMap<String, Object> properties = new LinkedHashMap<>();
			LinkedHashMap<String, Object> connection = new LinkedHashMap<>();
			connection.put("properties", new LinkedHashMap<>());
			properties.put("connection", connection);
			definitionDto.setProperties(properties);
			List<DataSourceDefinitionDto> definitionDtoList = new ArrayList<>();
			definitionDtoList.add(definitionDto);
			when(dataSourceDefinitionService.findAllDto(any(Query.class), eq(userDetail))).thenReturn(definitionDtoList);
			ApiDefinitionVo actual = modulesService.apiDefinition(userDetail);
			assertEquals(1, actual.getConnections().size());
			assertNull(actual.getConnections().get(0).getSsl());
			assertNull(actual.getConnections().get(0).getSslCA());
		}
	}

	@Nested
	@DisplayName("ActiveApis Method Tests")
	class ActiveApisTest {
		UserDetail userDetail;

		@BeforeEach
		void beforeEach() {
			userDetail = mock(UserDetail.class);
			when(userDetail.getCustomerId()).thenReturn("testCustomerId");
			when(userDetail.getUserId()).thenReturn("testUserId");
			MongoTemplate mongoOperations = mock(MongoTemplate.class);
			when(mongoOperations.bulkOps(BulkOperations.BulkMode.ORDERED, ModulesEntity.class)).thenReturn(mock(BulkOperations.class));
			ReflectionTestUtils.setField(modulesService, "mongoOperations", mongoOperations);
			modulesService = spy(modulesService);
		}

		@Test
		@DisplayName("test activeApis when apis list is empty")
		void testActiveApisWhenApisEmpty() {
			ApiDefinitionVo apiDefinitionVo = new ApiDefinitionVo();
			doReturn(new ArrayList<>()).when(modulesService).findAllActiveApi(ModuleStatusEnum.ACTIVE);

			List<ModulesDto> result = modulesService.activeApis(apiDefinitionVo, userDetail);

			assertTrue(result.isEmpty());
			assertNull(apiDefinitionVo.getApis());
			assertNull(apiDefinitionVo.getConnections());
		}

		@Test
		@DisplayName("test activeApis when apis list is null")
		void testActiveApisWhenApisNull() {
			ApiDefinitionVo apiDefinitionVo = new ApiDefinitionVo();
			doReturn(null).when(modulesService).findAllActiveApi(ModuleStatusEnum.ACTIVE);

			List<ModulesDto> result = modulesService.activeApis(apiDefinitionVo, userDetail);

			assertTrue(result.isEmpty());
		}

		@Test
		@DisplayName("test activeApis with MongoDB connection using URI")
		void testActiveApisWithMongoDBUsingUri() {
			ApiDefinitionVo apiDefinitionVo = new ApiDefinitionVo();
			ObjectId connectionId = new ObjectId();
			List<ModulesDto> apis = new ArrayList<>();
			ModulesDto modulesDto = new ModulesDto();
			modulesDto.setId(new ObjectId());
			modulesDto.setConnection(connectionId);
			apis.add(modulesDto);
			doReturn(apis).when(modulesService).findAllActiveApi(ModuleStatusEnum.ACTIVE);

			DataSourceConnectionDto dataSourceConnectionDto = new DataSourceConnectionDto();
			dataSourceConnectionDto.setId(connectionId);
			dataSourceConnectionDto.setDatabase_type("MongoDB");
			Map<String, Object> config = new HashMap<>();
			config.put("uri", "mongodb://root:test123@localhost:27017/test?authSource=admin");
			dataSourceConnectionDto.setConfig(config);
			List<DataSourceConnectionDto> connectionDtoList = new ArrayList<>();
			connectionDtoList.add(dataSourceConnectionDto);
			when(dataSourceService.findAll(any(Query.class))).thenReturn(connectionDtoList);

			DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
			definitionDto.setType("MongoDB");
			LinkedHashMap<String, Object> properties = new LinkedHashMap<>();
			LinkedHashMap<String, Object> connection = new LinkedHashMap<>();
			connection.put("properties", new LinkedHashMap<>());
			properties.put("connection", connection);
			definitionDto.setProperties(properties);
			List<DataSourceDefinitionDto> definitionDtoList = new ArrayList<>();
			definitionDtoList.add(definitionDto);
			when(dataSourceDefinitionService.findAllDto(any(Query.class), eq(userDetail))).thenReturn(definitionDtoList);

			List<ModulesDto> result = modulesService.activeApis(apiDefinitionVo, userDetail);

			assertFalse(result.isEmpty());
			assertNotNull(apiDefinitionVo.getConnections());
			assertEquals(1, apiDefinitionVo.getConnections().size());
			assertNotNull(apiDefinitionVo.getApis());
		}

		@Test
		@DisplayName("test activeApis with MongoDB connection using params (no URI)")
		void testActiveApisWithMongoDBUsingParams() {
			ApiDefinitionVo apiDefinitionVo = new ApiDefinitionVo();
			ObjectId connectionId = new ObjectId();
			List<ModulesDto> apis = new ArrayList<>();
			ModulesDto modulesDto = new ModulesDto();
			modulesDto.setId(new ObjectId());
			modulesDto.setConnection(connectionId);
			apis.add(modulesDto);
			doReturn(apis).when(modulesService).findAllActiveApi(ModuleStatusEnum.ACTIVE);

			DataSourceConnectionDto dataSourceConnectionDto = new DataSourceConnectionDto();
			dataSourceConnectionDto.setId(connectionId);
			dataSourceConnectionDto.setDatabase_type("MongoDB");
			Map<String, Object> config = new HashMap<>();
			config.put("user", "root");
			config.put("password", "test123");
			config.put("host", "localhost:27017");
			config.put("database", "test");
			dataSourceConnectionDto.setConfig(config);
			List<DataSourceConnectionDto> connectionDtoList = new ArrayList<>();
			connectionDtoList.add(dataSourceConnectionDto);
			when(dataSourceService.findAll(any(Query.class))).thenReturn(connectionDtoList);

			DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
			definitionDto.setType("MongoDB");
			LinkedHashMap<String, Object> properties = new LinkedHashMap<>();
			LinkedHashMap<String, Object> connection = new LinkedHashMap<>();
			connection.put("properties", new LinkedHashMap<>());
			properties.put("connection", connection);
			definitionDto.setProperties(properties);
			List<DataSourceDefinitionDto> definitionDtoList = new ArrayList<>();
			definitionDtoList.add(definitionDto);
			when(dataSourceDefinitionService.findAllDto(any(Query.class), eq(userDetail))).thenReturn(definitionDtoList);

			List<ModulesDto> result = modulesService.activeApis(apiDefinitionVo, userDetail);

			assertFalse(result.isEmpty());
			assertNotNull(apiDefinitionVo.getConnections());
			assertEquals(1, apiDefinitionVo.getConnections().size());
		}

		@Test
		@DisplayName("test activeApis with non-MongoDB connection type")
		void testActiveApisWithNonMongoDBConnection() {
			ApiDefinitionVo apiDefinitionVo = new ApiDefinitionVo();
			ObjectId connectionId = new ObjectId();
			List<ModulesDto> apis = new ArrayList<>();
			ModulesDto modulesDto = new ModulesDto();
			modulesDto.setId(new ObjectId());
			modulesDto.setConnection(connectionId);
			apis.add(modulesDto);
			doReturn(apis).when(modulesService).findAllActiveApi(ModuleStatusEnum.ACTIVE);

			DataSourceConnectionDto dataSourceConnectionDto = new DataSourceConnectionDto();
			dataSourceConnectionDto.setId(connectionId);
			dataSourceConnectionDto.setDatabase_type("MySQL");
			Map<String, Object> config = new HashMap<>();
			config.put("host", "localhost");
			config.put("port", 3306);
			config.put("database", "testdb");
			dataSourceConnectionDto.setConfig(config);
			List<DataSourceConnectionDto> connectionDtoList = new ArrayList<>();
			connectionDtoList.add(dataSourceConnectionDto);
			when(dataSourceService.findAll(any(Query.class))).thenReturn(connectionDtoList);

			DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
			definitionDto.setType("MySQL");
			LinkedHashMap<String, Object> properties = new LinkedHashMap<>();
			LinkedHashMap<String, Object> connection = new LinkedHashMap<>();
			connection.put("properties", new LinkedHashMap<>());
			properties.put("connection", connection);
			definitionDto.setProperties(properties);
			List<DataSourceDefinitionDto> definitionDtoList = new ArrayList<>();
			definitionDtoList.add(definitionDto);
			when(dataSourceDefinitionService.findAllDto(any(Query.class), eq(userDetail))).thenReturn(definitionDtoList);

			List<ModulesDto> result = modulesService.activeApis(apiDefinitionVo, userDetail);

			assertFalse(result.isEmpty());
			assertNotNull(apiDefinitionVo.getConnections());
			assertEquals(1, apiDefinitionVo.getConnections().size());
		}

		@Test
		@DisplayName("test activeApis with Oracle connection type and SID config")
		void testActiveApisWithOracleAndSIDConfig() {
			ApiDefinitionVo apiDefinitionVo = new ApiDefinitionVo();
			ObjectId connectionId = new ObjectId();
			List<ModulesDto> apis = new ArrayList<>();
			ModulesDto modulesDto = new ModulesDto();
			modulesDto.setId(new ObjectId());
			modulesDto.setConnection(connectionId);
			apis.add(modulesDto);
			doReturn(apis).when(modulesService).findAllActiveApi(ModuleStatusEnum.ACTIVE);

			DataSourceConnectionDto dataSourceConnectionDto = new DataSourceConnectionDto();
			dataSourceConnectionDto.setId(connectionId);
			dataSourceConnectionDto.setDatabase_type("Oracle");
			Map<String, Object> config = new HashMap<>();
			config.put("thinType", "SID");
			config.put("sid", "ORCL");
			config.put("host", "localhost");
			config.put("port", 1521);
			dataSourceConnectionDto.setConfig(config);
			List<DataSourceConnectionDto> connectionDtoList = new ArrayList<>();
			connectionDtoList.add(dataSourceConnectionDto);
			when(dataSourceService.findAll(any(Query.class))).thenReturn(connectionDtoList);

			DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
			definitionDto.setType("Oracle");
			LinkedHashMap<String, Object> properties = new LinkedHashMap<>();
			LinkedHashMap<String, Object> connection = new LinkedHashMap<>();
			connection.put("properties", new LinkedHashMap<>());
			properties.put("connection", connection);
			definitionDto.setProperties(properties);
			List<DataSourceDefinitionDto> definitionDtoList = new ArrayList<>();
			definitionDtoList.add(definitionDto);
			when(dataSourceDefinitionService.findAllDto(any(Query.class), eq(userDetail))).thenReturn(definitionDtoList);

			List<ModulesDto> result = modulesService.activeApis(apiDefinitionVo, userDetail);

			assertFalse(result.isEmpty());
			assertNotNull(apiDefinitionVo.getConnections());
			assertEquals(1, apiDefinitionVo.getConnections().size());
			assertEquals("ORCL", apiDefinitionVo.getConnections().get(0).getDatabase_name());
		}

		@Test
		@DisplayName("test activeApis with multiple connections")
		void testActiveApisWithMultipleConnections() {
			ApiDefinitionVo apiDefinitionVo = new ApiDefinitionVo();
			ObjectId connectionId1 = new ObjectId();
			ObjectId connectionId2 = new ObjectId();

			List<ModulesDto> apis = new ArrayList<>();
			ModulesDto modulesDto1 = new ModulesDto();
			modulesDto1.setId(new ObjectId());
			modulesDto1.setConnection(connectionId1);
			apis.add(modulesDto1);
			ModulesDto modulesDto2 = new ModulesDto();
			modulesDto2.setId(new ObjectId());
			modulesDto2.setConnection(connectionId2);
			apis.add(modulesDto2);
			doReturn(apis).when(modulesService).findAllActiveApi(ModuleStatusEnum.ACTIVE);

			DataSourceConnectionDto conn1 = new DataSourceConnectionDto();
			conn1.setId(connectionId1);
			conn1.setDatabase_type("MongoDB");
			Map<String, Object> config1 = new HashMap<>();
			config1.put("uri", "mongodb://root:test@localhost:27017/db1");
			conn1.setConfig(config1);

			DataSourceConnectionDto conn2 = new DataSourceConnectionDto();
			conn2.setId(connectionId2);
			conn2.setDatabase_type("MySQL");
			Map<String, Object> config2 = new HashMap<>();
			config2.put("host", "localhost");
			conn2.setConfig(config2);

			List<DataSourceConnectionDto> connectionDtoList = Arrays.asList(conn1, conn2);
			when(dataSourceService.findAll(any(Query.class))).thenReturn(connectionDtoList);

			DataSourceDefinitionDto defMongo = new DataSourceDefinitionDto();
			defMongo.setType("MongoDB");
			LinkedHashMap<String, Object> propMongo = new LinkedHashMap<>();
			LinkedHashMap<String, Object> connMongo = new LinkedHashMap<>();
			connMongo.put("properties", new LinkedHashMap<>());
			propMongo.put("connection", connMongo);
			defMongo.setProperties(propMongo);

			DataSourceDefinitionDto defMysql = new DataSourceDefinitionDto();
			defMysql.setType("MySQL");
			LinkedHashMap<String, Object> propMysql = new LinkedHashMap<>();
			LinkedHashMap<String, Object> connMysql = new LinkedHashMap<>();
			connMysql.put("properties", new LinkedHashMap<>());
			propMysql.put("connection", connMysql);
			defMysql.setProperties(propMysql);

			List<DataSourceDefinitionDto> definitionDtoList = Arrays.asList(defMongo, defMysql);
			when(dataSourceDefinitionService.findAllDto(any(Query.class), eq(userDetail))).thenReturn(definitionDtoList);

			List<ModulesDto> result = modulesService.activeApis(apiDefinitionVo, userDetail);

			assertFalse(result.isEmpty());
			assertNotNull(apiDefinitionVo.getConnections());
			assertEquals(2, apiDefinitionVo.getConnections().size());
		}

		@Test
		@DisplayName("test activeApis when exception occurs during processing")
		void testActiveApisWhenExceptionOccurs() {
			ApiDefinitionVo apiDefinitionVo = new ApiDefinitionVo();
			ObjectId connectionId = new ObjectId();
			List<ModulesDto> apis = new ArrayList<>();
			ModulesDto modulesDto = new ModulesDto();
			modulesDto.setId(new ObjectId());
			modulesDto.setConnection(connectionId);
			apis.add(modulesDto);
			doReturn(apis).when(modulesService).findAllActiveApi(ModuleStatusEnum.ACTIVE);

			DataSourceConnectionDto dataSourceConnectionDto = new DataSourceConnectionDto();
			dataSourceConnectionDto.setId(connectionId);
			dataSourceConnectionDto.setDatabase_type("MongoDB");
			Map<String, Object> config = new HashMap<>();
			config.put("uri", "invalid-uri");
			dataSourceConnectionDto.setConfig(config);
			List<DataSourceConnectionDto> connectionDtoList = new ArrayList<>();
			connectionDtoList.add(dataSourceConnectionDto);
			when(dataSourceService.findAll(any(Query.class))).thenReturn(connectionDtoList);

			DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
			definitionDto.setType("MongoDB");
			LinkedHashMap<String, Object> properties = new LinkedHashMap<>();
			LinkedHashMap<String, Object> connection = new LinkedHashMap<>();
			connection.put("properties", new LinkedHashMap<>());
			properties.put("connection", connection);
			definitionDto.setProperties(properties);
			List<DataSourceDefinitionDto> definitionDtoList = new ArrayList<>();
			definitionDtoList.add(definitionDto);
			when(dataSourceDefinitionService.findAllDto(any(Query.class), eq(userDetail))).thenReturn(definitionDtoList);

			List<ModulesDto> result = modulesService.activeApis(apiDefinitionVo, userDetail);

			assertFalse(result.isEmpty());
			assertNotNull(apiDefinitionVo.getConnections());
			assertEquals(1, apiDefinitionVo.getConnections().size());
		}

		@Test
		@DisplayName("test activeApis logs warning when MongoDB URI parsing fails")
		void testActiveApisWhenMongoDbUriParsingFails() {
			ApiDefinitionVo apiDefinitionVo = new ApiDefinitionVo();
			ObjectId connectionId = new ObjectId();
			ModulesDto modulesDto = new ModulesDto();
			modulesDto.setId(new ObjectId());
			modulesDto.setConnection(connectionId);
			doReturn(List.of(modulesDto)).when(modulesService).findAllActiveApi(ModuleStatusEnum.ACTIVE);

			DataSourceConnectionDto dataSourceConnectionDto = new DataSourceConnectionDto();
			dataSourceConnectionDto.setId(connectionId);
			dataSourceConnectionDto.setDatabase_type("MongoDB");
			Map<String, Object> config = new HashMap<>();
			config.put("isUri", true);
			config.put("uri", "xxx");
			dataSourceConnectionDto.setConfig(config);
			when(dataSourceService.findAll(any(Query.class))).thenReturn(List.of(dataSourceConnectionDto));

			DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
			definitionDto.setType("MongoDB");
			LinkedHashMap<String, Object> properties = new LinkedHashMap<>();
			LinkedHashMap<String, Object> connection = new LinkedHashMap<>();
			connection.put("properties", new LinkedHashMap<>());
			properties.put("connection", connection);
			definitionDto.setProperties(properties);
			when(dataSourceDefinitionService.findAllDto(any(Query.class), eq(userDetail)))
					.thenReturn(List.of(definitionDto));

			List<ModulesDto> result = assertDoesNotThrow(
					() -> modulesService.activeApis(apiDefinitionVo, userDetail));

			assertNotNull(result);
			assertEquals("xxx", dataSourceConnectionDto.getConfig().get("uri"));
		}

		@Test
		@DisplayName("connection 已被历史导入写坏时，按 datasource 解析连接（TAP-12425）")
		void testActiveApisResolvesConnectionByDataSource() {
			ApiDefinitionVo apiDefinitionVo = new ApiDefinitionVo();
			ObjectId realConnection = new ObjectId("68a1b2c3d4e5f60718293a4b");
			List<ModulesDto> apis = new ArrayList<>();
			ModulesDto modulesDto = new ModulesDto();
			modulesDto.setId(new ObjectId());
			// 库里存量脏数据：connection 是导入时被 Jackson 重建出来的随机 ObjectId
			modulesDto.setConnection(new ObjectId("68a1b2c33861f4f43eb56485"));
			modulesDto.setDataSource(realConnection.toHexString());
			apis.add(modulesDto);
			doReturn(apis).when(modulesService).findAllActiveApi(ModuleStatusEnum.ACTIVE);

			DataSourceConnectionDto dataSourceConnectionDto = new DataSourceConnectionDto();
			dataSourceConnectionDto.setId(realConnection);
			dataSourceConnectionDto.setDatabase_type("MongoDB");
			Map<String, Object> config = new HashMap<>();
			config.put("uri", "mongodb://root:test123@localhost:27017/test?authSource=admin");
			dataSourceConnectionDto.setConfig(config);
			when(dataSourceService.findAll(any(Query.class))).thenReturn(Lists.newArrayList(dataSourceConnectionDto));

			DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
			definitionDto.setType("MongoDB");
			LinkedHashMap<String, Object> properties = new LinkedHashMap<>();
			LinkedHashMap<String, Object> connection = new LinkedHashMap<>();
			connection.put("properties", new LinkedHashMap<>());
			properties.put("connection", connection);
			definitionDto.setProperties(properties);
			when(dataSourceDefinitionService.findAllDto(any(Query.class), eq(userDetail)))
					.thenReturn(Lists.newArrayList(definitionDto));

			List<ModulesDto> result = modulesService.activeApis(apiDefinitionVo, userDetail);

			assertEquals(1, result.size());
			assertNotNull(apiDefinitionVo.getConnections());
			assertEquals(1, apiDefinitionVo.getConnections().size());
			assertEquals(realConnection.toHexString(), String.valueOf(apiDefinitionVo.getConnections().get(0).getId()));
		}

		@Test
		@DisplayName("connection 与 datasource 均缺失的 API 被跳过而非抛 NPE（TAP-12425）")
		void testActiveApisSkipsApiWithoutResolvableConnection() {
			ApiDefinitionVo apiDefinitionVo = new ApiDefinitionVo();
			List<ModulesDto> apis = new ArrayList<>();
			ModulesDto broken = new ModulesDto();
			broken.setId(new ObjectId());
			broken.setName("broken_api");
			apis.add(broken);
			doReturn(apis).when(modulesService).findAllActiveApi(ModuleStatusEnum.ACTIVE);

			List<ModulesDto> result = assertDoesNotThrow(
					() -> modulesService.activeApis(apiDefinitionVo, userDetail));

			assertTrue(result.isEmpty());
			verify(dataSourceService, never()).findAll(any(Query.class));
		}
	}

	@Nested
	class CheckoutFieldAliasNameIsValidTest {
		@Test
		void testNotAnyFields() {
			List<Field> fields = new ArrayList();
			Path path = new Path();
			path.setFields(fields);
			Assertions.assertThrows(BizException.class, () -> {
				try {
					modulesService.checkoutFieldAliasNameIsValid(path);
				} catch (BizException e) {
					Assertions.assertEquals(e.getErrorCode(), "module.save.check.not-empty");
					throw e;
				}
			});
		}

		@Test
		void testNotRepeat() {
			List<Field> fields = new ArrayList();
			Path path = new Path();
			path.setFields(fields);
			Field field = new Field();
			field.setFieldAlias("test");
			fields.add(field);
			Assertions.assertDoesNotThrow(() -> modulesService.checkoutFieldAliasNameIsValid(path));
		}

		@Test
		void testRepeat() {
			List<Field> fields = new ArrayList();
			Path path = new Path();
			path.setFields(fields);
			Field field = new Field();
			field.setFieldName("test");
			field.setFieldAlias("test");
			fields.add(field);
			Field field1 = new Field();
			field1.setFieldName("test1");
			field1.setFieldAlias("test");
			fields.add(field1);
			Assertions.assertThrows(BizException.class, () -> {
				try {
					modulesService.checkoutFieldAliasNameIsValid(path);
				} catch (BizException e) {
					Assertions.assertEquals(e.getErrorCode(), "module.save.check.repat");
					throw e;
				}
			});
		}

		@Test
		void testRepeat2() {
			List<Field> fields = new ArrayList();
			Path path = new Path();
			path.setFields(fields);
			Field field = new Field();
			field.setFieldName("test.oid");
			field.setFieldAlias("test");
			fields.add(field);
			Field field1 = new Field();
			field1.setFieldName("test.mid");
			field1.setFieldAlias("test");
			fields.add(field1);
			Assertions.assertThrows(BizException.class, () -> {
				try {
					modulesService.checkoutFieldAliasNameIsValid(path);
				} catch (BizException e) {
					Assertions.assertEquals(e.getErrorCode(), "module.save.check.repat");
					throw e;
				}
			});
		}
	}

	@Nested
	class ServerTest {
		ModulesService mService;
		ModulesRepository mRepository;

		DataSourceService dService;
		DataSourceDefinitionService dDefinitionService;

		@BeforeEach
		void init() {
			mService = mock(ModulesService.class);
			mRepository = mock(ModulesRepository.class);
			dService = mock(DataSourceService.class);
			dDefinitionService = mock(DataSourceDefinitionService.class);
			ReflectionTestUtils.setField(mService, "dataSourceService", dService);
			ReflectionTestUtils.setField(mService, "dataSourceDefinitionService", dDefinitionService);
			ReflectionTestUtils.setField(mService, "textEncryptionRuleService", textEncryptionRuleService);
		}

		@Nested
		class FindByIdTest {
			@Test
			void testWithPathSettingIfNeed() {
				String id = new ObjectId().toHexString();

				ModulesDto entity = new ModulesDto();
				entity.setConnection(new ObjectId());
				when(mService.findById(anyString())).thenCallRealMethod();
				when(mService.findById(any(ObjectId.class))).thenReturn(entity);
				when(dService.findById(any(ObjectId.class))).thenReturn(null);
				ModulesDetailVo byId = mService.findById(id);
				Assertions.assertNotNull(byId.getPathSetting());
				Assertions.assertEquals(PathSetting.DEFAULT_PATH_SETTING, byId.getPathSetting());
			}

			@Test
			void testWithPathSettingIfNeed2() {
				String id = new ObjectId().toHexString();
				ModulesDto entity = new ModulesDto();
				entity.setConnection(new ObjectId());
				when(mService.findById(anyString())).thenCallRealMethod();
				when(mService.findById(any(ObjectId.class))).thenReturn(entity);
				when(dService.findById(any(ObjectId.class))).thenReturn(new DataSourceConnectionDto());
				ModulesDetailVo byId = mService.findById(id);
				Assertions.assertNotNull(byId.getPathSetting());
				Assertions.assertEquals(PathSetting.DEFAULT_PATH_SETTING, byId.getPathSetting());
			}
		}


		@Nested
		class FindAllActiveApiTest {
			@Test
			void testNormal() {
				List<ModulesDto> apis = new ArrayList<>();
				ModulesDto dto = new ModulesDto();
				apis.add(dto);
				ModuleStatusEnum moduleStatusEnum = ModuleStatusEnum.ACTIVE;
				when(mService.findAllActiveApi(any())).thenCallRealMethod();
				when(mService.findAll(any(Query.class))).thenReturn(apis);
				List<ModulesDto> allActiveApi = mService.findAllActiveApi(moduleStatusEnum);
				Assertions.assertNotNull(allActiveApi);
				Assertions.assertEquals(1, allActiveApi.size());
				Assertions.assertEquals(PathSetting.DEFAULT_PATH_SETTING, allActiveApi.get(0).getPathSetting());
			}

			@Test
			void testNull() {
				when(mService.findAllActiveApi(null)).thenCallRealMethod();
				when(mService.findAll(any(Query.class))).thenReturn(null);
				List<ModulesDto> allActiveApi = mService.findAllActiveApi(null);
				Assertions.assertNotNull(allActiveApi);
				Assertions.assertEquals(0, allActiveApi.size());
				verify(mService, times(0)).findAll(any(Query.class));
			}
		}

		@Nested
		class textEncryptionRuleTest {
			@Test
			void testEmpty() {
				ApiDefinitionVo apiDefinitionVo = new ApiDefinitionVo();
				apiDefinitionVo.setApis(new ArrayList<>());
				doCallRealMethod().when(mService).textEncryptionRule(any(ApiDefinitionVo.class));
				mService.textEncryptionRule(apiDefinitionVo);
				Assertions.assertNull(apiDefinitionVo.getTextEncryptionRules());
			}

			@Test
			void testIdsEmpty() {
				ApiDefinitionVo apiDefinitionVo = new ApiDefinitionVo();
				List<ModulesDto> apis = new ArrayList<>();
				apiDefinitionVo.setApis(apis);
				List<Path> paths = new ArrayList<>();
				Path path = new Path();
				path.setFields(new ArrayList<>());
				path.getFields().add(new Field());
				path.getFields().get(0).setTextEncryptionRuleIds(new ArrayList<>());
				paths.add(path);
				ModulesDto dto = new ModulesDto();
				dto.setPaths(paths);
				apis.add(dto);
				List<TextEncryptionRuleDto> result = new ArrayList<>();
				result.add(new TextEncryptionRuleDto());
				result.get(0).setId(new ObjectId());
				result.get(0).setName("oid");
				when(textEncryptionRuleService.getById(anyList())).thenReturn(result);
				doCallRealMethod().when(mService).textEncryptionRule(any(ApiDefinitionVo.class));
				mService.textEncryptionRule(apiDefinitionVo);
				Assertions.assertNull(apiDefinitionVo.getTextEncryptionRules());
			}

			@Test
			void testNormal() {
				ApiDefinitionVo apiDefinitionVo = new ApiDefinitionVo();
				List<ModulesDto> apis = new ArrayList<>();
				apiDefinitionVo.setApis(apis);
				List<Path> paths = new ArrayList<>();
				Path path = new Path();
				path.setFields(new ArrayList<>());
				path.getFields().add(new Field());
				path.getFields().get(0).setTextEncryptionRuleIds(Lists.newArrayList(new ObjectId().toHexString()));
				paths.add(path);
				ModulesDto dto = new ModulesDto();
				dto.setPaths(paths);
				apis.add(dto);
				List<TextEncryptionRuleDto> result = new ArrayList<>();
				result.add(new TextEncryptionRuleDto());
				result.get(0).setId(new ObjectId());
				result.get(0).setName("oid");
				when(textEncryptionRuleService.getById(anyList())).thenReturn(result);
				doCallRealMethod().when(mService).textEncryptionRule(any(ApiDefinitionVo.class));
				mService.textEncryptionRule(apiDefinitionVo);
				Assertions.assertNotNull(apiDefinitionVo.getTextEncryptionRules());
				Assertions.assertTrue(apiDefinitionVo.getTextEncryptionRules().isEmpty());
			}
		}
	}

	@Test
	void testRepeat() {
		List<Field> fields = new ArrayList();
		Path path = new Path();
		path.setFields(fields);
		Field field = new Field();
		field.setFieldName("test");
		field.setFieldAlias("test");
		fields.add(field);
		Field field1 = new Field();
		field1.setFieldName("test1");
		field1.setFieldAlias("test");
		fields.add(field1);
		Assertions.assertThrows(BizException.class, () -> {
			try {
				modulesService.checkoutFieldAliasNameIsValid(path);
			} catch (BizException e) {
				Assertions.assertEquals(e.getErrorCode(), "module.save.check.repat");
				throw e;
			}
		});
	}

	@Test
	void testRepeat2() {
		List<Field> fields = new ArrayList();
		Path path = new Path();
		path.setFields(fields);
		Field field = new Field();
		field.setFieldName("test.oid");
		field.setFieldAlias("test");
		fields.add(field);
		Field field1 = new Field();
		field1.setFieldName("test.mid");
		field1.setFieldAlias("test");
		fields.add(field1);
		Assertions.assertThrows(BizException.class, () -> {
			try {
				modulesService.checkoutFieldAliasNameIsValid(path);
			} catch (BizException e) {
				Assertions.assertEquals(e.getErrorCode(), "module.save.check.repat");
				throw e;
			}
		});
	}

	@Nested
	class batchLoadTaskTest {
		HttpServletResponse response;
		List<String> ids;
		UserDetail user;
		FileService fileService = mock(FileService.class);
		MetadataInstancesService metadataInstancesService = mock(MetadataInstancesService.class);

		@BeforeEach
		void init() {
			modulesService = spy(modulesService);
			ReflectionTestUtils.setField(modulesService, "fileService", fileService);
			ReflectionTestUtils.setField(modulesService, "metadataInstancesService", metadataInstancesService);
			response = mock(HttpServletResponse.class);
			ids = new ArrayList<>();
			ids.add("68833dd27415ff02c8d6d916");
			user = mock(UserDetail.class);
		}

		@Test
		void testNormal() {
			List<ModulesDto> allModules = new ArrayList<>();
			ModulesDto modulesDto = new ModulesDto();
			modulesDto.setId(new ObjectId("68833dd27415ff02c8d6d916"));
			modulesDto.setConnectionId("678f0f788fe8a57f8a0c635d");
			allModules.add(modulesDto);
			doReturn(allModules).when(modulesService).findAllModulesByIds(ids);
			DataSourceConnectionDto dataSourceConnectionDto = mock(DataSourceConnectionDto.class);
			when(dataSourceConnectionDto.getId()).thenReturn(new ObjectId("678f0f788fe8a57f8a0c635d"));
			doReturn(dataSourceConnectionDto).when(dataSourceService).findById(any(ObjectId.class));
			Map<String, Object> config = new HashMap<>();
			String uri = "mongodb://root:******@mongo-ssl.internal.tapdata.io:27018/test?authSource=admin&ssl=true";
			config.put("uri", uri);
			config.put("ssl", true);
			config.put("sslKey", "----test key----");
			config.put("__connectionType", "source_and_target");
			when(dataSourceConnectionDto.getConfig()).thenReturn(config);
			modulesService.batchLoadTask(response, ids, user);
			assertEquals("", config.get("uri"));
			verify(fileService, times(1)).viewImg1(anyString(), any(HttpServletResponse.class), anyString());
		}
	}

	@Nested
	class isBasePathAndVersionRepeatTest {
		@Test
		void testNotRepeat() {
			when(modulesService.count(any(Query.class))).thenReturn(0L);
			boolean basePathAndVersionRepeat = modulesService.isBasePathAndVersionRepeat(new ObjectId(), "test", "1.0", "test");
            assertFalse(basePathAndVersionRepeat);
		}

		@Test
		void testRepeat() {
			when(modulesService.count(any(Query.class))).thenReturn(1L);
			boolean basePathAndVersionRepeat = modulesService.isBasePathAndVersionRepeat(null, "test", "1.0", "test");
			assertTrue(basePathAndVersionRepeat);
		}
	}

	@Nested
	class pathsTest {
		@Test
		void testNormal() {
			String paths = modulesService.paths("test", "1.0", "test");
			assertEquals("1.0/test/test", paths);
		}
		@Test
		void testNull() {
			String paths = modulesService.paths(null, null, null);
			assertEquals("", paths);
		}

		@Test
		void testEmpty() {
			String paths = modulesService.paths("", "", "");
			assertEquals("", paths);
		}
		@Test
		void testNullAndEmpty() {
			String paths = modulesService.paths(null, "", "");
			assertEquals("", paths);
		}
		@Test
		void testNullAndEmpty2() {
			String paths = modulesService.paths("", null, "");
			assertEquals("", paths);
		}
		@Test
		void testNullAndEmpty3() {
			String paths = modulesService.paths("", "", null);
			assertEquals("", paths);
		}
		@Test
		void testNullAndEmpty4() {
			String paths = modulesService.paths(null, null, "");
			assertEquals("", paths);
		}
		@Test
		void testNullAndEmpty5() {
			String paths = modulesService.paths(null, "", null);
			assertEquals("", paths);
		}
		@Test
		void testNullAndEmpty6() {
			String paths = modulesService.paths("", null, null);
			assertEquals("", paths);
		}
		@Test
		void testNullAndEmpty7() {
			String paths = modulesService.paths(null, "", "");
			assertEquals("", paths);
		}
	}

	@Nested
	class getApiWorkerInfoTest {
		@Test
		void testNormal() {
			WorkerDto one = new WorkerDto();
			when(workerService.findOne(any(Query.class))).thenReturn(one);
			List<ApiServerWorkerInfo> apiWorkerInfo = modulesService.getApiWorkerInfo(new ObjectId().toHexString(), 1);
			assertEquals(1, apiWorkerInfo.size());
		}

		@Test
		void testNullWorkerCount() {
			WorkerDto one = new WorkerDto();
			when(workerService.findOne(any(Query.class))).thenReturn(one);
			List<ApiServerWorkerInfo> apiWorkerInfo = modulesService.getApiWorkerInfo(new ObjectId().toHexString(), null);
			assertEquals(0, apiWorkerInfo.size());
		}

		@Test
		void testLessZeroWorkerCount() {
			WorkerDto one = new WorkerDto();
			when(workerService.findOne(any(Query.class))).thenReturn(one);
			List<ApiServerWorkerInfo> apiWorkerInfo = modulesService.getApiWorkerInfo(new ObjectId().toHexString(), -1);
			assertEquals(0, apiWorkerInfo.size());
		}

		@Test
		void testEqualsZeroWorkerCount() {
			WorkerDto one = new WorkerDto();
			when(workerService.findOne(any(Query.class))).thenReturn(one);
			List<ApiServerWorkerInfo> apiWorkerInfo = modulesService.getApiWorkerInfo(new ObjectId().toHexString(), 0);
			assertEquals(0, apiWorkerInfo.size());
		}

		@Test
		void testWorkerInfo() {
			String workerInfoJson = "{\n" +
					"      \"workers\": {\n" +
					"        \"11\": {\n" +
					"          \"oid\": \"68bb9330661d7713deee3a6b\",\n" +
					"          \"id\": 11,\n" +
					"          \"pid\": 39097,\n" +
					"          \"worker_status\": \"listening\",\n" +
					"          \"worker_start_time\": 1757323402512,\n" +
					"          \"metricValues\": {\n" +
					"            \"CpuUsage\": 0,\n" +
					"            \"HeapMemoryUsage\": 41549824,\n" +
					"            \"lastUpdateTime\": \"2025-09-08T10:00:15.057Z\"\n" +
					"          },\n" +
					"          \"name\": \"Worker-1\",\n" +
					"          \"sort\": 0\n" +
					"        },\n" +
					"        \"12\": {\n" +
					"          \"oid\": \"68bb9330661d7713deee3a6e\",\n" +
					"          \"id\": 12,\n" +
					"          \"pid\": 39125,\n" +
					"          \"worker_status\": \"listening\",\n" +
					"          \"worker_start_time\": 1757323403013,\n" +
					"          \"metricValues\": {\n" +
					"            \"CpuUsage\": 0,\n" +
					"            \"HeapMemoryUsage\": 41566208,\n" +
					"            \"lastUpdateTime\": \"2025-09-08T10:00:15.057Z\"\n" +
					"          },\n" +
					"          \"name\": \"Worker-2\",\n" +
					"          \"sort\": 1\n" +
					"        },\n" +
					"        \"13\": {\n" +
					"          \"oid\": \"68bb9330661d7713deee3a6f\",\n" +
					"          \"id\": 13,\n" +
					"          \"pid\": 39154,\n" +
					"          \"worker_status\": \"listening\",\n" +
					"          \"worker_start_time\": 1757323403510,\n" +
					"          \"metricValues\": {\n" +
					"            \"CpuUsage\": 0,\n" +
					"            \"HeapMemoryUsage\": 43630592,\n" +
					"            \"lastUpdateTime\": \"2025-09-08T10:00:15.057Z\"\n" +
					"          },\n" +
					"          \"name\": \"Worker-3\",\n" +
					"          \"sort\": 2\n" +
					"        },\n" +
					"        \"14\": {\n" +
					"          \"oid\": \"68bb9330661d7713deee3a70\",\n" +
					"          \"id\": 14,\n" +
					"          \"pid\": 39186,\n" +
					"          \"worker_status\": \"listening\",\n" +
					"          \"worker_start_time\": 1757323404023,\n" +
					"          \"metricValues\": {\n" +
					"            \"CpuUsage\": 0,\n" +
					"            \"HeapMemoryUsage\": 43728896,\n" +
					"            \"lastUpdateTime\": \"2025-09-08T10:00:15.057Z\"\n" +
					"          },\n" +
					"          \"name\": \"Worker-2\",\n" +
					"          \"sort\": 3\n" +
					"        },\n" +
					"        \"15\": {\n" +
					"          \"oid\": \"68bb9330661d7713deee3a71\",\n" +
					"          \"id\": 15,\n" +
					"          \"pid\": 39449,\n" +
					"          \"worker_status\": \"listening\",\n" +
					"          \"worker_start_time\": 1757323404571,\n" +
					"          \"metricValues\": {\n" +
					"            \"CpuUsage\": 0,\n" +
					"            \"HeapMemoryUsage\": 43794432,\n" +
					"            \"lastUpdateTime\": \"2025-09-08T10:00:15.057Z\"\n" +
					"          },\n" +
					"          \"name\": \"Worker-5\",\n" +
					"          \"sort\": 4\n" +
					"        },\n" +
					"        \"16\": {\n" +
					"          \"oid\": \"68bb9330661d7713deee3a72\",\n" +
					"          \"id\": 16,\n" +
					"          \"pid\": 39474,\n" +
					"          \"worker_status\": \"listening\",\n" +
					"          \"worker_start_time\": 1757323405085,\n" +
					"          \"metricValues\": {\n" +
					"            \"CpuUsage\": 0,\n" +
					"            \"HeapMemoryUsage\": 43646976,\n" +
					"            \"lastUpdateTime\": \"2025-09-08T10:00:15.057Z\"\n" +
					"          },\n" +
					"          \"sort\": 5\n" +
					"        },\n" +
					"        \"17\": {\n" +
					"          \"oid\": \"68bb9330661d7713deee3a73\",\n" +
					"          \"id\": 17,\n" +
					"          \"pid\": 39499,\n" +
					"          \"worker_status\": \"listening\",\n" +
					"          \"worker_start_time\": 1757323405588,\n" +
					"          \"metricValues\": {\n" +
					"            \"CpuUsage\": 0,\n" +
					"            \"HeapMemoryUsage\": 43237376,\n" +
					"            \"lastUpdateTime\": \"2025-09-08T10:00:15.057Z\"\n" +
					"          },\n" +
					"          \"name\": \"Worker-7\",\n" +
					"          \"sort\": 6\n" +
					"        },\n" +
					"        \"18\": {\n" +
					"          \"oid\": \"68bb9330661d7713deee3a74\",\n" +
					"          \"id\": 18,\n" +
					"          \"pid\": 39524,\n" +
					"          \"worker_status\": \"listening\",\n" +
					"          \"worker_start_time\": 1757323406093,\n" +
					"          \"metricValues\": {\n" +
					"            \"CpuUsage\": 0,\n" +
					"            \"HeapMemoryUsage\": 43433984,\n" +
					"            \"lastUpdateTime\": \"2025-09-08T10:00:15.057Z\"\n" +
					"          },\n" +
					"          \"name\": \"Worker-8\",\n" +
					"          \"sort\": 7\n" +
					"        },\n" +
					"        \"19\": {\n" +
					"          \"oid\": \"68bb9330661d7713deee3a75\",\n" +
					"          \"id\": 19,\n" +
					"          \"pid\": 39549,\n" +
					"          \"worker_status\": \"listening\",\n" +
					"          \"worker_start_time\": 1757323406599,\n" +
					"          \"metricValues\": {\n" +
					"            \"CpuUsage\": 0,\n" +
					"            \"HeapMemoryUsage\": 43270144,\n" +
					"            \"lastUpdateTime\": \"2025-09-08T10:00:15.057Z\"\n" +
					"          },\n" +
					"          \"name\": \"Worker-9\",\n" +
					"          \"sort\": 8\n" +
					"        },\n" +
					"        \"20\": {\n" +
					"          \"oid\": \"68bb9330661d7713deee3a76\",\n" +
					"          \"id\": 20,\n" +
					"          \"pid\": 39574,\n" +
					"          \"worker_status\": \"listening\",\n" +
					"          \"worker_start_time\": 1757323407111,\n" +
					"          \"metricValues\": {\n" +
					"            \"CpuUsage\": 0,\n" +
					"            \"HeapMemoryUsage\": 43319296,\n" +
					"            \"lastUpdateTime\": \"2025-09-08T10:00:15.057Z\"\n" +
					"          },\n" +
					"          \"name\": \"Worker-10\",\n" +
					"          \"sort\": 9\n" +
					"        }\n" +
					"      },\n" +
					"      \"worker_process_id\": 38486,\n" +
					"      \"worker_process_start_time\": 1757323393373,\n" +
					"      \"worker_process_end_time\": null,\n" +
					"      \"status\": \"running\",\n" +
					"      \"exit_code\": null,\n" +
					"      \"metricValues\": {\n" +
					"        \"HeapMemoryUsage\": 1144.875,\n" +
					"        \"CpuUsage\": 2.8,\n" +
					"        \"lastUpdateTime\": \"2025-09-08T10:00:15.057Z\"\n" +
					"      }\n" +
					"    }";
			ApiServerStatus jsonObject = JSON.parseObject(workerInfoJson, ApiServerStatus.class);
			WorkerDto one = new WorkerDto();
			one.setWorkerStatus(jsonObject);
			when(workerService.findOne(any(Query.class))).thenReturn(one);
			List<ApiServerWorkerInfo> apiWorkerInfo = modulesService.getApiWorkerInfo(new ObjectId().toHexString(), 10);
			assertEquals(10, apiWorkerInfo.size());
		}
	}
    @Nested
    @DisplayName("BatchImport with ImportModeEnum Tests")
    class BatchImportWithImportModeTest {
        private List<ModulesDto> modulesDtos;
        private UserDetail user;
        private com.tapdata.tm.commons.task.dto.ImportModeEnum importMode;
        private Map<String, DataSourceConnectionDto> conMap;
        private Map<String, MetadataInstancesDto> metaMap;
        private ModulesDto moduleDto;
        private ModulesDto existingModule;
        private DataSourceConnectionDto connectionDto;

        @BeforeEach
        void setUp() {
            modulesService = spy(new ModulesService(modulesRepository));
            modulesDtos = new ArrayList<>();
            user = mock(UserDetail.class);
            importMode = com.tapdata.tm.commons.task.dto.ImportModeEnum.REPLACE;
            conMap = new HashMap<>();
            metaMap = new HashMap<>();

            // Setup module DTO
            moduleDto = new ModulesDto();
            moduleDto.setId(new ObjectId("662877df9179877be8b37075"));
            moduleDto.setName("test_module");
            moduleDto.setConnectionId("662877df9179877be8b37074");
            modulesDtos.add(moduleDto);

            // Setup existing module
            existingModule = new ModulesDto();
            existingModule.setId(new ObjectId("662877df9179877be8b37076"));
            existingModule.setName("test_module");

            // Setup connection DTO
            connectionDto = new DataSourceConnectionDto();
            connectionDto.setId(new ObjectId("662877df9179877be8b37077"));
            connectionDto.setName("new_connection");
            conMap.put("662877df9179877be8b37074", connectionDto);
        }

        @Test
        @DisplayName("test batchImport with REPLACE mode - existing module")
        void testBatchImportReplaceModeWithExistingModule() {
            // Setup
            importMode = com.tapdata.tm.commons.task.dto.ImportModeEnum.REPLACE;

            doReturn(existingModule).when(modulesService).findOne(any(Query.class), eq(user));
            doNothing().when(modulesService).handleReplaceMode(moduleDto, existingModule, user, conMap,new HashMap<>());

            // Execute
            modulesService.batchImport(modulesDtos, user, importMode, conMap, metaMap);

            // Verify
            verify(modulesService, times(1)).handleReplaceMode(moduleDto, existingModule, user, conMap,new HashMap<>());
            assertEquals(false, moduleDto.getIsDeleted());
            assertEquals(ModuleStatusEnum.PENDING.getValue(), moduleDto.getStatus());
        }

        @Test
        @DisplayName("test batchImport with REPLACE mode - no existing module")
        void testBatchImportReplaceModeNoExistingModule() {
            // Setup
            importMode = com.tapdata.tm.commons.task.dto.ImportModeEnum.REPLACE;

            doReturn(null).when(modulesService).findOne(any(Query.class), eq(user));
            doNothing().when(modulesService).handleReplaceMode(moduleDto, null, user, conMap,new HashMap<>());

            // Execute
            modulesService.batchImport(modulesDtos, user, importMode, conMap, metaMap);

            // Verify
            verify(modulesService, times(1)).handleReplaceMode(moduleDto, null, user, conMap,new HashMap<>());
        }

        @Test
        @DisplayName("test batchImport with IMPORT_AS_COPY mode")
        void testBatchImportCopyMode() {
            // Setup
            importMode = com.tapdata.tm.commons.task.dto.ImportModeEnum.IMPORT_AS_COPY;

            doNothing().when(modulesService).handleImportAsCopyMode(moduleDto, user, conMap);

            // Execute
            modulesService.batchImport(modulesDtos, user, importMode, conMap, metaMap);

            // Verify
            verify(modulesService, times(1)).handleImportAsCopyMode(moduleDto, user, conMap);
        }

        @Test
        @DisplayName("test batchImport with CANCEL_IMPORT mode - existing module")
        void testBatchImportCancelModeWithExistingModule() {
            // Setup
            importMode = com.tapdata.tm.commons.task.dto.ImportModeEnum.CANCEL_IMPORT;

            doReturn(existingModule).when(modulesService).findOne(any(Query.class), eq(user));

            // Execute
            modulesService.batchImport(modulesDtos, user, importMode, conMap, metaMap);

            // Verify - should return early without calling any handle methods
            verify(modulesService, never()).handleReplaceMode(any(), any(), any(), any(),any());
            verify(modulesService, never()).handleImportAsCopyMode(any(), any(), any());
        }

        @Test
        @DisplayName("test batchImport with CANCEL_IMPORT mode - no existing module but connection duplicate")
        void testBatchImportCancelModeWithConnectionDuplicate() {
            // Setup
            importMode = com.tapdata.tm.commons.task.dto.ImportModeEnum.CANCEL_IMPORT;

            doReturn(null).when(modulesService).findOne(any(Query.class), eq(user));
            doReturn(true).when(modulesService).checkConnectionIdDuplicate(moduleDto, conMap);

            // Execute
            modulesService.batchImport(modulesDtos, user, importMode, conMap, metaMap);

            // Verify - should return early without calling handle methods
            verify(modulesService, never()).handleReplaceMode(any(), any(), any(), any(),any());
            verify(modulesService, never()).handleImportAsCopyMode(any(), any(), any());
        }

        @Test
        @DisplayName("test batchImport with CANCEL_IMPORT mode - no existing module and no connection duplicate")
        void testBatchImportCancelModeNoConnectionDuplicate() {
            // Setup
            importMode = com.tapdata.tm.commons.task.dto.ImportModeEnum.CANCEL_IMPORT;

            doReturn(null).when(modulesService).findOne(any(Query.class), eq(user));
            doReturn(false).when(modulesService).checkConnectionIdDuplicate(moduleDto, conMap);
            doNothing().when(modulesService).handleImportAsCopyMode(moduleDto, user, conMap);

            // Execute
            modulesService.batchImport(modulesDtos, user, importMode, conMap, metaMap);

            // Verify
            verify(modulesService, times(1)).handleImportAsCopyMode(moduleDto, user, conMap);
        }

        @Test
        @DisplayName("GROUP_IMPORT：connection 被 JSON 往返改写后，按 datasource 重建（TAP-12425）")
        void testBatchImportGroupModeRepairsConnectionFromDataSource() {
            importMode = com.tapdata.tm.commons.task.dto.ImportModeEnum.GROUP_IMPORT;
            ObjectId realConnection = new ObjectId("68a1b2c3d4e5f60718293a4b");
            // 导出包里 connection 被 Jackson 写成 {"timestamp":..,"date":..}，回读得到的是另一个 ObjectId
            moduleDto.setConnection(new ObjectId("68a1b2c33861f4f43eb56485"));
            moduleDto.setConnectionId(realConnection.toHexString());
            moduleDto.setDataSource(realConnection.toHexString());
            doNothing().when(modulesService).handleGroupImportModuleMode(eq(moduleDto), eq(user), any());

            modulesService.batchImport(modulesDtos, user, importMode, conMap, metaMap);

            assertEquals(realConnection, moduleDto.getConnection());
        }

        @Test
        @DisplayName("GROUP_IMPORT：connection 反序列化为 null 时，同样按 datasource 重建（TAP-12425）")
        void testBatchImportGroupModeRepairsNullConnection() {
            importMode = com.tapdata.tm.commons.task.dto.ImportModeEnum.GROUP_IMPORT;
            ObjectId realConnection = new ObjectId("68a1b2c3d4e5f60718293a4b");
            moduleDto.setConnection(null);
            moduleDto.setConnectionId(null);
            moduleDto.setDataSource(realConnection.toHexString());
            doNothing().when(modulesService).handleGroupImportModuleMode(eq(moduleDto), eq(user), any());

            modulesService.batchImport(modulesDtos, user, importMode, conMap, metaMap);

            assertEquals(realConnection, moduleDto.getConnection());
            assertEquals(realConnection.toHexString(), moduleDto.getConnectionId());
        }

        @Test
        @DisplayName("datasource 不可用时回退到 connectionId 重建 connection（TAP-12425）")
        void testBatchImportRepairsConnectionFromConnectionId() {
            importMode = com.tapdata.tm.commons.task.dto.ImportModeEnum.GROUP_IMPORT;
            ObjectId realConnection = new ObjectId("68a1b2c3d4e5f60718293a4b");
            moduleDto.setConnection(new ObjectId("68a1b2c33861f4f43eb56485"));
            moduleDto.setConnectionId(realConnection.toHexString());
            moduleDto.setDataSource(null);
            doNothing().when(modulesService).handleGroupImportModuleMode(eq(moduleDto), eq(user), any());

            modulesService.batchImport(modulesDtos, user, importMode, conMap, metaMap);

            assertEquals(realConnection, moduleDto.getConnection());
            assertEquals(realConnection.toHexString(), moduleDto.getDataSource());
        }

        @Test
        @DisplayName("datasource / connectionId 都不可用时保留原 connection，交由 conMap 映射（TAP-12425）")
        void testBatchImportKeepsConnectionWhenNoTrustedSource() {
            importMode = com.tapdata.tm.commons.task.dto.ImportModeEnum.GROUP_IMPORT;
            ObjectId original = new ObjectId("68a1b2c33861f4f43eb56485");
            moduleDto.setConnection(original);
            moduleDto.setConnectionId(null);
            moduleDto.setDataSource(null);
            doNothing().when(modulesService).handleGroupImportModuleMode(eq(moduleDto), eq(user), any());

            modulesService.batchImport(modulesDtos, user, importMode, conMap, metaMap);

            assertEquals(original, moduleDto.getConnection());
        }
    }

    @Nested
    @DisplayName("HandleReplaceMode Tests")
    class HandleReplaceModeTest {
        private ModulesDto moduleDto;
        private ModulesDto existingModule;
        private UserDetail user;
        private Map<String, DataSourceConnectionDto> conMap;
        private ModulesRepository repository;

        @BeforeEach
        void setUp() {
            modulesService = spy(new ModulesService(modulesRepository));
            moduleDto = new ModulesDto();
            moduleDto.setId(new ObjectId("662877df9179877be8b37075"));
            moduleDto.setName("test_module");
            moduleDto.setConnectionId("662877df9179877be8b37074");

            existingModule = new ModulesDto();
            existingModule.setId(new ObjectId("662877df9179877be8b37076"));
            existingModule.setName("test_module");

            user = mock(UserDetail.class);
            conMap = new HashMap<>();

            DataSourceConnectionDto connectionDto = new DataSourceConnectionDto();
            connectionDto.setId(new ObjectId("662877df9179877be8b37077"));
            conMap.put("662877df9179877be8b37074", connectionDto);

            repository = mock(ModulesRepository.class);
            ReflectionTestUtils.setField(modulesService, "repository", repository);
        }

        @Test
        @DisplayName("test handleReplaceMode with existing module")
        void testHandleReplaceModeWithExistingModule() {
            // Setup
            doNothing().when(modulesService).updateConnectionIds(moduleDto, conMap);
            doReturn(1L).when(modulesService).updateByWhere(any(Query.class), eq(moduleDto), eq(user));
			existingModule.setStatus(ModuleStatusEnum.PENDING.getValue());
            // Execute
            modulesService.handleReplaceMode(moduleDto, existingModule, user, conMap,new HashMap<>());

            // Verify
            assertEquals(existingModule.getId(), moduleDto.getId());
            verify(modulesService, times(1)).updateConnectionIds(moduleDto, conMap);
            verify(modulesService, times(1)).updateByWhere(any(Query.class), eq(moduleDto), eq(user));
        }

        @Test
        @DisplayName("test handleReplaceMode without existing module - no existing by ID")
        void testHandleReplaceModeWithoutExistingModuleNoExistingById() {
            // Setup
            doReturn(null).when(modulesService).findOne(any(Query.class));
            doNothing().when(modulesService).updateConnectionIds(moduleDto, conMap);
            when(repository.importEntity(any(ModulesEntity.class), eq(user))).thenReturn(new ModulesEntity());
            doReturn(new ModulesEntity()).when(modulesService).convertToEntity(eq(ModulesEntity.class), eq(moduleDto));

            // Execute
            modulesService.handleReplaceMode(moduleDto, null, user, conMap,new HashMap<>());

            // Verify
            assertEquals(new ObjectId("662877df9179877be8b37075"), moduleDto.getId()); // ID should remain unchanged
            verify(modulesService, times(1)).updateConnectionIds(moduleDto, conMap);
            verify(repository, times(1)).importEntity(any(ModulesEntity.class), eq(user));
        }

        @Test
        @DisplayName("test handleReplaceMode without existing module - existing by ID")
        void testHandleReplaceModeWithoutExistingModuleExistingById() {
            // Setup
            ModulesDto existingById = new ModulesDto();
            existingById.setId(new ObjectId("662877df9179877be8b37075"));

            doReturn(existingById).when(modulesService).findOne(any(Query.class));
            doNothing().when(modulesService).updateConnectionIds(moduleDto, conMap);
            when(repository.importEntity(any(ModulesEntity.class), eq(user))).thenReturn(new ModulesEntity());
            doReturn(new ModulesEntity()).when(modulesService).convertToEntity(eq(ModulesEntity.class), eq(moduleDto));

            // Execute
            modulesService.handleReplaceMode(moduleDto, null, user, conMap,new HashMap<>());

            // Verify
            assertNotEquals(new ObjectId("662877df9179877be8b37075"), moduleDto.getId()); // ID should be changed
            verify(modulesService, times(1)).updateConnectionIds(moduleDto, conMap);
            verify(repository, times(1)).importEntity(any(ModulesEntity.class), eq(user));
        }
    }

    @Nested
    @DisplayName("HandleImportAsCopyMode Tests")
    class HandleImportAsCopyModeTest {
        private ModulesDto moduleDto;
        private ModulesDto existingModuleById;
        private UserDetail user;
        private Map<String, DataSourceConnectionDto> conMap;
        private ModulesRepository repository;

        @BeforeEach
        void setUp() {
            modulesService = spy(new ModulesService(modulesRepository));
            moduleDto = new ModulesDto();
            moduleDto.setId(new ObjectId("662877df9179877be8b37075"));
            moduleDto.setName("test_module");
            moduleDto.setConnectionId("662877df9179877be8b37074");

            existingModuleById = new ModulesDto();
            existingModuleById.setId(new ObjectId("662877df9179877be8b37075"));
            existingModuleById.setName("existing_module");

            user = mock(UserDetail.class);
            conMap = new HashMap<>();

            DataSourceConnectionDto connectionDto = new DataSourceConnectionDto();
            connectionDto.setId(new ObjectId("662877df9179877be8b37077"));
            conMap.put("662877df9179877be8b37074", connectionDto);

            repository = mock(ModulesRepository.class);
            ReflectionTestUtils.setField(modulesService, "repository", repository);
        }

        @Test
        @DisplayName("test handleImportAsCopyMode with existing module by ID")
        void testHandleImportAsCopyModeWithExistingById() {
            // Setup
            doReturn(existingModuleById).when(modulesService).findOne(any(Query.class));
            doNothing().when(modulesService).updateConnectionIds(moduleDto, conMap);
            when(repository.importEntity(any(ModulesEntity.class), eq(user))).thenReturn(new ModulesEntity());
            doReturn(new ModulesEntity()).when(modulesService).convertToEntity(eq(ModulesEntity.class), eq(moduleDto));

            modulesService.handleImportAsCopyMode(moduleDto, user, conMap);

            // Verify
            assertNotEquals(new ObjectId("662877df9179877be8b37075"), moduleDto.getId()); // ID should be changed
            verify(modulesService, times(1)).updateConnectionIds(moduleDto, conMap);
            verify(repository, times(1)).importEntity(any(ModulesEntity.class), eq(user));
        }

        @Test
        @DisplayName("test handleImportAsCopyMode with no existing module by ID")
        void testHandleImportAsCopyModeNoExistingById() {
            // Setup
            doReturn(null).when(modulesService).findOne(any(Query.class));
            doNothing().when(modulesService).updateConnectionIds(moduleDto, conMap);
            when(repository.importEntity(any(ModulesEntity.class), eq(user))).thenReturn(new ModulesEntity());
            doReturn(new ModulesEntity()).when(modulesService).convertToEntity(eq(ModulesEntity.class), eq(moduleDto));

            // Execute
            modulesService.handleImportAsCopyMode(moduleDto, user, conMap);

            // Verify
            assertEquals(new ObjectId("662877df9179877be8b37075"), moduleDto.getId()); // ID should remain unchanged
            verify(modulesService, times(1)).updateConnectionIds(moduleDto, conMap);
            verify(repository, times(1)).importEntity(any(ModulesEntity.class), eq(user));
        }

        @Test
        @DisplayName("test handleImportAsCopyMode preserves name even with conflict")
        void testHandleImportAsCopyModeWithNameConflict() {
            // Setup
            doReturn(null).when(modulesService).findOne(any(Query.class));
            doNothing().when(modulesService).updateConnectionIds(moduleDto, conMap);
            when(repository.importEntity(any(ModulesEntity.class), eq(user))).thenReturn(new ModulesEntity());
            doReturn(new ModulesEntity()).when(modulesService).convertToEntity(eq(ModulesEntity.class), eq(moduleDto));

            // Execute
            modulesService.handleImportAsCopyMode(moduleDto, user, conMap);

            // Verify: name should NOT be modified (no _import suffix), use _id for uniqueness
            assertEquals("test_module", moduleDto.getName());
            verify(modulesService, never()).checkTaskNameNotError(anyString(), eq(user), eq(null));
            verify(repository, times(1)).importEntity(any(ModulesEntity.class), eq(user));
        }
    }

    @Nested
    @DisplayName("Utility Methods Tests")
    class UtilityMethodsTest {
        private ModulesDto moduleDto;
        private UserDetail user;
        private Map<String, DataSourceConnectionDto> conMap;

        @BeforeEach
        void setUp() {
            modulesService = spy(new ModulesService(modulesRepository));
            moduleDto = new ModulesDto();
            moduleDto.setConnectionId("662877df9179877be8b37074");

            user = mock(UserDetail.class);
            conMap = new HashMap<>();
        }

        @Test
        @DisplayName("test findExistingModuleByName with existing module")
        void testFindExistingModuleByNameWithExistingModule() {
            // Setup
            ModulesDto existingModule = new ModulesDto();
            existingModule.setName("test_module");

            doReturn(existingModule).when(modulesService).findOne(any(Query.class), eq(user));

            // Execute
            ModulesDto result = modulesService.findExistingModuleByName("test_module", user);

            // Verify
            assertNotNull(result);
            assertEquals("test_module", result.getName());
            verify(modulesService, times(1)).findOne(any(Query.class), eq(user));
        }

        @Test
        @DisplayName("test findExistingModuleByName with no existing module")
        void testFindExistingModuleByNameNoExistingModule() {
            // Setup
            doReturn(null).when(modulesService).findOne(any(Query.class), eq(user));

            // Execute
            ModulesDto result = modulesService.findExistingModuleByName("test_module", user);

            // Verify
            assertNull(result);
            verify(modulesService, times(1)).findOne(any(Query.class), eq(user));
        }

        @Test
        @DisplayName("test updateConnectionIds with existing connection mapping")
        void testUpdateConnectionIdsWithExistingMapping() {
            // Setup
            DataSourceConnectionDto connectionDto = new DataSourceConnectionDto();
            connectionDto.setId(new ObjectId("662877df9179877be8b37077"));
            connectionDto.setDatabase_type("mysql");
            connectionDto.setName("test-mysql-connection");
            conMap.put("662877df9179877be8b37074", connectionDto);

            // Execute
            modulesService.updateConnectionIds(moduleDto,conMap);

            // Verify
            assertEquals("662877df9179877be8b37077", moduleDto.getConnectionId());
            assertEquals(new ObjectId("662877df9179877be8b37077"), moduleDto.getConnection());
            assertEquals("662877df9179877be8b37077", moduleDto.getDataSource());
            assertEquals("test-mysql-connection", moduleDto.getConnectionName());
            assertEquals("mysql", moduleDto.getConnectionType());
        }

        @Test
        @DisplayName("test updateConnectionIds with no connection mapping")
        void testUpdateConnectionIdsNoMapping() {
            // Setup
            String originalConnectionId = moduleDto.getConnectionId();
            ObjectId originalConnection = moduleDto.getConnection();

            // Execute
            modulesService.updateConnectionIds(moduleDto,conMap);

            // Verify
            assertEquals(originalConnectionId, moduleDto.getConnectionId());
            assertEquals(originalConnection, moduleDto.getConnection());
        }

        @Test
        @DisplayName("test updateConnectionIds with null connection mapping value")
        void testUpdateConnectionIdsNullMappingValue() {
            // Setup
            conMap.put("662877df9179877be8b37074", null);
            String originalConnectionId = moduleDto.getConnectionId();
            ObjectId originalConnection = moduleDto.getConnection();

            // Execute
            modulesService.updateConnectionIds(moduleDto,conMap);

            // Verify
            assertEquals(originalConnectionId, moduleDto.getConnectionId());
            assertEquals(originalConnection, moduleDto.getConnection());
        }

        @Test
        @DisplayName("test checkConnectionIdDuplicate with existing connection")
        void testCheckConnectionIdDuplicateWithExistingConnection() {
            // Setup
            DataSourceConnectionDto connectionDto = new DataSourceConnectionDto();
            connectionDto.setId(new ObjectId("662877df9179877be8b37077"));
            conMap.put("662877df9179877be8b37074", connectionDto);

            // Execute
            boolean result = modulesService.checkConnectionIdDuplicate( moduleDto, conMap);

            // Verify
            assertFalse(result);
        }

        @Test
        @DisplayName("test checkConnectionIdDuplicate with null connection mapping")
        void testCheckConnectionIdDuplicateWithNullMapping() {
            // Setup
            conMap.put("662877df9179877be8b37074", null);

            // Execute
            boolean result = modulesService.checkConnectionIdDuplicate( moduleDto, conMap);

            // Verify
            assertTrue(result);
        }

        @Test
        @DisplayName("test checkConnectionIdDuplicate with no connection mapping")
        void testCheckConnectionIdDuplicateNoMapping() {
            // Setup - empty conMap

            // Execute
            boolean result = modulesService.checkConnectionIdDuplicate( moduleDto, conMap);

            // Verify
            assertFalse(result);
        }

        @Test
        @DisplayName("test checkConnectionIdDuplicate with null connection ID")
        void testCheckConnectionIdDuplicateNullConnectionId() {
            // Setup
            moduleDto.setConnectionId(null);

            // Execute
            boolean result = modulesService.checkConnectionIdDuplicate( moduleDto, conMap);

            // Verify
            assertFalse(result);
        }
    }

    @Nested
    class NameExistsTest {
        @BeforeEach
        void setUp() {
            modulesService = spy(modulesService);
        }

        @Test
        void testNameExistsWithNullApiIdAndNameExists() {
            String name = "testModule";
            doReturn(1L).when(modulesService).count(any(Query.class));

            boolean result = modulesService.nameExists(null, name);

            assertTrue(result);
        }

        @Test
        void testNameExistsWithNullApiIdAndNameNotExists() {
            String name = "testModule";
            doReturn(0L).when(modulesService).count(any(Query.class));

            boolean result = modulesService.nameExists(null, name);

            assertFalse(result);
        }

        @Test
        void testNameExistsWithApiIdAndNameExists() {
            ObjectId apiId = new ObjectId();
            String name = "testModule";
            doReturn(1L).when(modulesService).count(any(Query.class));

            boolean result = modulesService.nameExists(apiId, name);

            assertTrue(result);
        }

        @Test
        void testNameExistsWithApiIdAndNameNotExists() {
            ObjectId apiId = new ObjectId();
            String name = "testModule";
            doReturn(0L).when(modulesService).count(any(Query.class));

            boolean result = modulesService.nameExists(apiId, name);

            assertFalse(result);
        }
    }

    @Nested
    @DisplayName("Method updateParamEncryption test")
    class UpdateParamEncryptionTest {
        UserDetail userDetail;
        UpdateEncryptionParam param;

        @BeforeEach
        void setUp() {
            userDetail = mock(UserDetail.class);
            param = new UpdateEncryptionParam();
        }

        @Test
        @DisplayName("test apiId is blank - should throw BizException")
        void testApiIdIsBlank() {
            param.setApiId("");
            BizException exception = assertThrows(BizException.class,
                    () -> modulesService.updateParamEncryption(param, userDetail));
            assertEquals("api.call.metric.process.id.required", exception.getErrorCode());
        }

        @Test
        @DisplayName("test apiId is null - should throw BizException")
        void testApiIdIsNull() {
            param.setApiId(null);
            BizException exception = assertThrows(BizException.class,
                    () -> modulesService.updateParamEncryption(param, userDetail));
            assertEquals("api.call.metric.process.id.required", exception.getErrorCode());
        }

        @Test
        @DisplayName("test apiId is invalid ObjectId - should throw BizException")
        void testApiIdIsInvalidObjectId() {
            param.setApiId("invalid-object-id");
            BizException exception = assertThrows(BizException.class,
                    () -> modulesService.updateParamEncryption(param, userDetail));
            assertEquals("api.call.metric.server.not.found", exception.getErrorCode());
        }

        @Test
        @DisplayName("test paths is empty - should return without update")
        void testPathsIsEmpty() {
            param.setApiId(new ObjectId().toHexString());
            param.setPaths(new ArrayList<>());
            assertDoesNotThrow(() -> modulesService.updateParamEncryption(param, userDetail));
            verify(modulesRepository, never()).update(any(Query.class), any(Update.class), any(UserDetail.class));
        }

        @Test
        @DisplayName("test paths is null - should return without update")
        void testPathsIsNull() {
            param.setApiId(new ObjectId().toHexString());
            param.setPaths(null);
            assertDoesNotThrow(() -> modulesService.updateParamEncryption(param, userDetail));
            verify(modulesRepository, never()).update(any(Query.class), any(Update.class), any(UserDetail.class));
        }

        @Test
        @DisplayName("test normal update - should call repository update")
        void testNormalUpdate() {
            ObjectId apiId = new ObjectId();
            param.setApiId(apiId.toHexString());
            List<Path> paths = new ArrayList<>();
            Path path = new Path();
            path.setName("testPath");
            paths.add(path);
            param.setPaths(paths);

            assertDoesNotThrow(() -> modulesService.updateParamEncryption(param, userDetail));
            verify(modulesRepository, times(1)).update(any(Query.class), any(Update.class), eq(userDetail));
        }
    }

    @Nested
    @DisplayName("Method withUnPublishApi test")
    class WithUnPublishApiTest {
        @BeforeEach
        void setUp() {
            modulesService = spy(modulesService);
        }

        @Test
        @DisplayName("test with publish apis and pending apis")
        void testWithPublishApisAndPendingApis() {
            List<ModulesDto> publishApis = new ArrayList<>();
            ModulesDto activeApi = new ModulesDto();
            activeApi.setId(new ObjectId());
            activeApi.setName("activeApi");
            activeApi.setApiVersion("v1");
            activeApi.setPrefix("api");
            activeApi.setBasePath("test");
            publishApis.add(activeApi);

            List<ModulesDto> pendingApis = new ArrayList<>();
            ModulesDto pendingApi = new ModulesDto();
            pendingApi.setId(new ObjectId());
            pendingApi.setName("pendingApi");
            pendingApi.setApiVersion("v2");
            pendingApi.setPrefix("api");
            pendingApi.setBasePath("pending");
            pendingApis.add(pendingApi);

            doReturn(pendingApis).when(modulesService).findAllActiveApi(ModuleStatusEnum.PENDING);

            List<ApiDefinitionVo.ApiInfo> result = modulesService.withUnPublishApi(publishApis);

            assertNotNull(result);
            assertEquals(2, result.size());
            assertTrue(result.get(0).isPublish());
            assertFalse(result.get(1).isPublish());
        }

        @Test
        @DisplayName("test with empty publish apis")
        void testWithEmptyPublishApis() {
            List<ModulesDto> publishApis = new ArrayList<>();
            List<ModulesDto> pendingApis = new ArrayList<>();
            ModulesDto pendingApi = new ModulesDto();
            pendingApi.setId(new ObjectId());
            pendingApi.setName("pendingApi");
            pendingApis.add(pendingApi);

            doReturn(pendingApis).when(modulesService).findAllActiveApi(ModuleStatusEnum.PENDING);

            List<ApiDefinitionVo.ApiInfo> result = modulesService.withUnPublishApi(publishApis);

            assertNotNull(result);
            assertEquals(1, result.size());
            assertFalse(result.get(0).isPublish());
        }

        @Test
        @DisplayName("test with empty pending apis")
        void testWithEmptyPendingApis() {
            List<ModulesDto> publishApis = new ArrayList<>();
            ModulesDto activeApi = new ModulesDto();
            activeApi.setId(new ObjectId());
            activeApi.setName("activeApi");
            publishApis.add(activeApi);

            doReturn(new ArrayList<>()).when(modulesService).findAllActiveApi(ModuleStatusEnum.PENDING);

            List<ApiDefinitionVo.ApiInfo> result = modulesService.withUnPublishApi(publishApis);

            assertNotNull(result);
            assertEquals(1, result.size());
            assertTrue(result.get(0).isPublish());
        }

        @Test
        @DisplayName("test with both empty")
        void testWithBothEmpty() {
            List<ModulesDto> publishApis = new ArrayList<>();
            doReturn(new ArrayList<>()).when(modulesService).findAllActiveApi(ModuleStatusEnum.PENDING);

            List<ApiDefinitionVo.ApiInfo> result = modulesService.withUnPublishApi(publishApis);

            assertNotNull(result);
            assertTrue(result.isEmpty());
        }
    }

    @Nested
    @DisplayName("Method withEncryptionRule test")
    class WithEncryptionRuleTest {
        @Test
        @DisplayName("test with empty apis list")
        void testWithEmptyApisList() {
            List<ModulesDto> apis = new ArrayList<>();
            assertDoesNotThrow(() -> modulesService.withEncryptionRule(apis));
            verify(textEncryptionRuleService, never()).getById(anySet());
        }

        @Test
        @DisplayName("test with null api in list")
        void testWithNullApiInList() {
            List<ModulesDto> apis = new ArrayList<>();
            apis.add(null);
            assertDoesNotThrow(() -> modulesService.withEncryptionRule(apis));
            verify(textEncryptionRuleService, never()).getById(anySet());
        }

        @Test
        @DisplayName("test with api having null paths")
        void testWithApiHavingNullPaths() {
            List<ModulesDto> apis = new ArrayList<>();
            ModulesDto api = new ModulesDto();
            api.setPaths(null);
            apis.add(api);
            assertDoesNotThrow(() -> modulesService.withEncryptionRule(apis));
            verify(textEncryptionRuleService, never()).getById(anySet());
        }

        @Test
        @DisplayName("test with api having empty paths")
        void testWithApiHavingEmptyPaths() {
            List<ModulesDto> apis = new ArrayList<>();
            ModulesDto api = new ModulesDto();
            api.setPaths(new ArrayList<>());
            apis.add(api);
            assertDoesNotThrow(() -> modulesService.withEncryptionRule(apis));
            verify(textEncryptionRuleService, never()).getById(anySet());
        }

        @Test
        @DisplayName("test with path having null params")
        void testWithPathHavingNullParams() {
            List<ModulesDto> apis = new ArrayList<>();
            ModulesDto api = new ModulesDto();
            List<Path> paths = new ArrayList<>();
            Path path = new Path();
            path.setParams(null);
            paths.add(path);
            api.setPaths(paths);
            apis.add(api);
            assertDoesNotThrow(() -> modulesService.withEncryptionRule(apis));
            verify(textEncryptionRuleService, never()).getById(anySet());
        }

        @Test
        @DisplayName("test with path having empty params")
        void testWithPathHavingEmptyParams() {
            List<ModulesDto> apis = new ArrayList<>();
            ModulesDto api = new ModulesDto();
            List<Path> paths = new ArrayList<>();
            Path path = new Path();
            path.setParams(new ArrayList<>());
            paths.add(path);
            api.setPaths(paths);
            apis.add(api);
            assertDoesNotThrow(() -> modulesService.withEncryptionRule(apis));
            verify(textEncryptionRuleService, never()).getById(anySet());
        }

        @Test
        @DisplayName("test with param having empty textEncryptionRuleIds")
        void testWithParamHavingEmptyTextEncryptionRuleIds() {
            List<ModulesDto> apis = new ArrayList<>();
            ModulesDto api = new ModulesDto();
            List<Path> paths = new ArrayList<>();
            Path path = new Path();
            List<Param> params = new ArrayList<>();
            Param param = new Param();
            param.setTextEncryptionRuleIds(new ArrayList<>());
            params.add(param);
            path.setParams(params);
            paths.add(path);
            api.setPaths(paths);
            apis.add(api);
            assertDoesNotThrow(() -> modulesService.withEncryptionRule(apis));
            verify(textEncryptionRuleService, never()).getById(anySet());
        }

        @Test
        @DisplayName("test with ruleDto returns empty")
        void testWithRuleDtoReturnsEmpty() {
            List<ModulesDto> apis = new ArrayList<>();
            ModulesDto api = new ModulesDto();
            List<Path> paths = new ArrayList<>();
            Path path = new Path();
            List<Param> params = new ArrayList<>();
            Param param = new Param();
            param.setTextEncryptionRuleIds(Lists.newArrayList("ruleId1"));
            params.add(param);
            path.setParams(params);
            paths.add(path);
            api.setPaths(paths);
            apis.add(api);

            when(textEncryptionRuleService.getById(anySet())).thenReturn(new ArrayList<>());

            assertDoesNotThrow(() -> modulesService.withEncryptionRule(apis));
            verify(textEncryptionRuleService, times(1)).getById(anySet());
        }

        @Test
        @DisplayName("test with ruleDto returns null")
        void testWithRuleDtoReturnsNull() {
            List<ModulesDto> apis = new ArrayList<>();
            ModulesDto api = new ModulesDto();
            List<Path> paths = new ArrayList<>();
            Path path = new Path();
            List<Param> params = new ArrayList<>();
            Param param = new Param();
            param.setTextEncryptionRuleIds(Lists.newArrayList("ruleId1"));
            params.add(param);
            path.setParams(params);
            paths.add(path);
            api.setPaths(paths);
            apis.add(api);

            when(textEncryptionRuleService.getById(anySet())).thenReturn(null);

            assertDoesNotThrow(() -> modulesService.withEncryptionRule(apis));
            verify(textEncryptionRuleService, times(1)).getById(anySet());
        }

        @Test
        @DisplayName("test normal process with valid rules")
        void testNormalProcessWithValidRules() {
            ObjectId ruleId = new ObjectId();
            List<ModulesDto> apis = new ArrayList<>();
            ModulesDto api = new ModulesDto();
            List<Path> paths = new ArrayList<>();
            Path path = new Path();
            List<Param> params = new ArrayList<>();
            Param param = new Param();
            param.setTextEncryptionRuleIds(Lists.newArrayList(ruleId.toHexString()));
            params.add(param);
            path.setParams(params);
            paths.add(path);
            api.setPaths(paths);
            apis.add(api);

            List<TextEncryptionRuleDto> ruleDtos = new ArrayList<>();
            TextEncryptionRuleDto ruleDto = new TextEncryptionRuleDto();
            ruleDto.setId(ruleId);
            ruleDto.setRegex("\\d+");
            ruleDto.setOutputChar("*");
            ruleDto.setOutputType(1);
            ruleDto.setOutputCount(5);
            ruleDtos.add(ruleDto);

            when(textEncryptionRuleService.getById(anySet())).thenReturn(ruleDtos);

            assertDoesNotThrow(() -> modulesService.withEncryptionRule(apis));
            verify(textEncryptionRuleService, times(1)).getById(anySet());
            assertNotNull(param.getTextEncryptionRule());
            assertEquals(1, param.getTextEncryptionRule().size());
            assertNull(param.getTextEncryptionRuleIds());
        }

        @Test
        @DisplayName("test with null path in paths list")
        void testWithNullPathInPathsList() {
            List<ModulesDto> apis = new ArrayList<>();
            ModulesDto api = new ModulesDto();
            List<Path> paths = new ArrayList<>();
            paths.add(null);
            api.setPaths(paths);
            apis.add(api);
            assertDoesNotThrow(() -> modulesService.withEncryptionRule(apis));
            verify(textEncryptionRuleService, never()).getById(anySet());
        }

        @Test
        @DisplayName("test with ruleDto having null id")
        void testWithRuleDtoHavingNullId() {
            ObjectId ruleId = new ObjectId();
            List<ModulesDto> apis = new ArrayList<>();
            ModulesDto api = new ModulesDto();
            List<Path> paths = new ArrayList<>();
            Path path = new Path();
            List<Param> params = new ArrayList<>();
            Param param = new Param();
            param.setTextEncryptionRuleIds(Lists.newArrayList(ruleId.toHexString()));
            params.add(param);
            path.setParams(params);
            paths.add(path);
            api.setPaths(paths);
            apis.add(api);

            List<TextEncryptionRuleDto> ruleDtos = new ArrayList<>();
            TextEncryptionRuleDto ruleDto = new TextEncryptionRuleDto();
            ruleDto.setId(null);
            ruleDtos.add(ruleDto);

            when(textEncryptionRuleService.getById(anySet())).thenReturn(ruleDtos);

            assertDoesNotThrow(() -> modulesService.withEncryptionRule(apis));
            assertTrue(param.getTextEncryptionRule().isEmpty());
        }

        @Test
        @DisplayName("test with null ruleDto in list")
        void testWithNullRuleDtoInList() {
            ObjectId ruleId = new ObjectId();
            List<ModulesDto> apis = new ArrayList<>();
            ModulesDto api = new ModulesDto();
            List<Path> paths = new ArrayList<>();
            Path path = new Path();
            List<Param> params = new ArrayList<>();
            Param param = new Param();
            param.setTextEncryptionRuleIds(Lists.newArrayList(ruleId.toHexString()));
            params.add(param);
            path.setParams(params);
            paths.add(path);
            api.setPaths(paths);
            apis.add(api);

            List<TextEncryptionRuleDto> ruleDtos = new ArrayList<>();
            ruleDtos.add(null);

            when(textEncryptionRuleService.getById(anySet())).thenReturn(ruleDtos);

            assertDoesNotThrow(() -> modulesService.withEncryptionRule(apis));
            assertTrue(param.getTextEncryptionRule().isEmpty());
        }
    }

    @Nested
    @DisplayName("Method toTextEncryption test")
    class ToTextEncryptionTest {
        @Test
        @DisplayName("test normal conversion")
        void testNormalConversion() {
            ObjectId ruleId = new ObjectId();
            TextEncryptionRuleDto from = new TextEncryptionRuleDto();
            from.setId(ruleId);
            from.setRegex("\\d{4}");
            from.setOutputChar("*");
            from.setOutputType(1);
            from.setOutputCount(4);

            TextEncryption result = modulesService.toTextEncryption(from);

            assertNotNull(result);
            assertEquals(ruleId.toHexString(), result.getId());
            assertEquals("\\d{4}", result.getRegex());
            assertEquals("*", result.getOutputChar());
            assertEquals(1, result.getOutputType());
            assertEquals(4, result.getOutputCount());
        }

        @Test
        @DisplayName("test with null regex")
        void testWithNullRegex() {
            ObjectId ruleId = new ObjectId();
            TextEncryptionRuleDto from = new TextEncryptionRuleDto();
            from.setId(ruleId);
            from.setRegex(null);
            from.setOutputChar("#");
            from.setOutputType(2);
            from.setOutputCount(3);

            TextEncryption result = modulesService.toTextEncryption(from);

            assertNotNull(result);
            assertEquals(ruleId.toHexString(), result.getId());
            assertNull(result.getRegex());
            assertEquals("#", result.getOutputChar());
            assertEquals(2, result.getOutputType());
            assertEquals(3, result.getOutputCount());
        }

        @Test
        @DisplayName("test with null outputChar")
        void testWithNullOutputChar() {
            ObjectId ruleId = new ObjectId();
            TextEncryptionRuleDto from = new TextEncryptionRuleDto();
            from.setId(ruleId);
            from.setRegex("[a-z]+");
            from.setOutputChar(null);
            from.setOutputType(0);
            from.setOutputCount(null);

            TextEncryption result = modulesService.toTextEncryption(from);

            assertNotNull(result);
            assertEquals(ruleId.toHexString(), result.getId());
            assertEquals("[a-z]+", result.getRegex());
            assertNull(result.getOutputChar());
            assertEquals(0, result.getOutputType());
            assertNull(result.getOutputCount());
        }

        @Test
        @DisplayName("test with all null values except id")
        void testWithAllNullValuesExceptId() {
            ObjectId ruleId = new ObjectId();
            TextEncryptionRuleDto from = new TextEncryptionRuleDto();
            from.setId(ruleId);
            from.setRegex(null);
            from.setOutputChar(null);
            from.setOutputType(null);
            from.setOutputCount(null);

            TextEncryption result = modulesService.toTextEncryption(from);

            assertNotNull(result);
            assertEquals(ruleId.toHexString(), result.getId());
            assertNull(result.getRegex());
            assertNull(result.getOutputChar());
            assertNull(result.getOutputType());
            assertNull(result.getOutputCount());
        }

        @Test
        @DisplayName("test with empty string values")
        void testWithEmptyStringValues() {
            ObjectId ruleId = new ObjectId();
            TextEncryptionRuleDto from = new TextEncryptionRuleDto();
            from.setId(ruleId);
            from.setRegex("");
            from.setOutputChar("");
            from.setOutputType(0);
            from.setOutputCount(0);

            TextEncryption result = modulesService.toTextEncryption(from);

            assertNotNull(result);
            assertEquals(ruleId.toHexString(), result.getId());
            assertEquals("", result.getRegex());
            assertEquals("", result.getOutputChar());
            assertEquals(0, result.getOutputType());
            assertEquals(0, result.getOutputCount());
        }
    }

	@Nested
	class parseTapTypeTest {
		@Test
		void testParseTapTypeListNullAndEmpty() {
			modulesService.parseTapType((List<ModulesDto>) null);
			modulesService.parseTapType(Collections.emptyList());
		}

		@Test
		void testParseTapTypeListFilterNullAndParse() {
			com.tapdata.tm.commons.schema.Field field = new com.tapdata.tm.commons.schema.Field();
			field.setTapType(com.tapdata.tm.modules.util.FieldTypeUtil.FILED_TYPE.get("String"));

			ModulesDto modulesDto = new ModulesDto();
			modulesDto.setPaths(null);
			modulesDto.setFields(List.of(field));

			List<ModulesDto> list = new ArrayList<>();
			list.add(null);
			list.add(modulesDto);
			modulesService.parseTapType(list);

			assertEquals("String", field.getSimpleTypeName());
		}

		@Test
		void testParseTapTypeModulesDtoNull() {
			modulesService.parseTapType((ModulesDto) null);
		}

		@Test
		void testParseTapTypeModulesDtoWithPathsAndFields() {
			com.tapdata.tm.commons.schema.Field pathField = new com.tapdata.tm.commons.schema.Field();
			pathField.setTapType(com.tapdata.tm.modules.util.FieldTypeUtil.FILED_TYPE.get("Array"));
			com.tapdata.tm.commons.schema.Field availableField = new com.tapdata.tm.commons.schema.Field();
			availableField.setTapType(com.tapdata.tm.modules.util.FieldTypeUtil.FILED_TYPE.get("Map"));
			com.tapdata.tm.commons.schema.Field requiredField = new com.tapdata.tm.commons.schema.Field();
			requiredField.setTapType(com.tapdata.tm.modules.util.FieldTypeUtil.FILED_TYPE.get("Boolean"));

			Path path1 = new Path();
			path1.setFields(List.of(pathField));
			path1.setAvailableQueryField(List.of(availableField));
			path1.setRequiredQueryField(List.of(requiredField));

			Path path2 = new Path();
			path2.setFields(null);
			path2.setAvailableQueryField(null);
			path2.setRequiredQueryField(null);

			com.tapdata.tm.commons.schema.Field rootField = new com.tapdata.tm.commons.schema.Field();
			rootField.setTapType(com.tapdata.tm.modules.util.FieldTypeUtil.FILED_TYPE.get("DateTime"));

			ModulesDto modulesDto = new ModulesDto();
			modulesDto.setPaths(List.of(path1, path2));
			modulesDto.setFields(List.of(rootField));

			modulesService.parseTapType(modulesDto);

			assertEquals("Array", pathField.getSimpleTypeName());
			assertEquals("Map", availableField.getSimpleTypeName());
			assertEquals("Boolean", requiredField.getSimpleTypeName());
			assertEquals("DateTime", rootField.getSimpleTypeName());
		}
	}

	@Nested
	class analyzeApiServerKey {
		@Test
		void testPassword() {
			ModulesService service = mock(ModulesService.class);
			DataSourceConnectionDto dataSourceConnectionDto = new DataSourceConnectionDto();
			LinkedHashMap connection = new LinkedHashMap();
			LinkedHashMap properties = new LinkedHashMap();
			LinkedHashMap info = new LinkedHashMap();
			connection.put("properties", properties);
			properties.put("key", info);
			info.put("apiServerKey", "abc");
			info.put("x-component", "Password");
			String parent = "parent";
			doCallRealMethod().when(service).analyzeApiServerKey(dataSourceConnectionDto, connection, parent);
			doNothing().when(service).setApiServerKey(any(DataSourceConnectionDto.class), anyString(), anyString());
			service.analyzeApiServerKey(dataSourceConnectionDto, connection, parent);
		}
		@Test
		void testPassword1() {
			ModulesService service = mock(ModulesService.class);
			DataSourceConnectionDto dataSourceConnectionDto = new DataSourceConnectionDto();
			LinkedHashMap connection = new LinkedHashMap();
			LinkedHashMap properties = new LinkedHashMap();
			LinkedHashMap info = new LinkedHashMap();
			connection.put("properties", properties);
			properties.put("key", info);
			info.put("apiServerKey", "abc");
			info.put("x-component", "Password1");
			String parent = "parent";
			doCallRealMethod().when(service).analyzeApiServerKey(dataSourceConnectionDto, connection, parent);
			doNothing().when(service).setApiServerKey(any(DataSourceConnectionDto.class), anyString(), anyString());
			service.analyzeApiServerKey(dataSourceConnectionDto, connection, parent);
		}
		@Test
		void testPassword2() {
			ModulesService service = mock(ModulesService.class);
			DataSourceConnectionDto dataSourceConnectionDto = new DataSourceConnectionDto();
			LinkedHashMap connection = new LinkedHashMap();
			LinkedHashMap properties = new LinkedHashMap();
			LinkedHashMap info = new LinkedHashMap();
			properties.put("key", info);
			connection.put("properties", properties);
			String parent = "parent";
			doCallRealMethod().when(service).analyzeApiServerKey(dataSourceConnectionDto, connection, parent);
			doNothing().when(service).setApiServerKey(any(DataSourceConnectionDto.class), anyString(), anyString());
			service.analyzeApiServerKey(dataSourceConnectionDto, connection, parent);
		}
	}

    @Nested
    @DisplayName("导入时恢复目标环境已删除的 API")
    class RestoreDeletedModuleOnImportTest {
        private ModulesDto moduleDto;
        private UserDetail user;
        private ModulesRepository repository;

        @BeforeEach
        void setUp() {
            modulesService = spy(new ModulesService(modulesRepository));
            moduleDto = new ModulesDto();
            moduleDto.setId(new ObjectId("662877df9179877be8b37075"));
            moduleDto.setName("test_api");
            // 目标环境这条记录已被 deleteLogicsById 置为 is_deleted:true
            moduleDto.setIsDeleted(true);

            user = mock(UserDetail.class);
            repository = mock(ModulesRepository.class);
            ReflectionTestUtils.setField(modulesService, "repository", repository);
        }

        /**
         * ModulesEntity.isDeleted 是包装类型 Boolean：DTO 上为 null 时 buildUpdateSet 会跳过它，
         * 目标环境里被删的同 _id 记录就会带着 is_deleted:true 留下来，导入报成功但 API 依然不可见。
         * batchImport 目前靠入口处的 setIsDeleted(false) 兜住这一点——这条测试守住它，别被顺手删掉。
         */
        @Test
        @DisplayName("batchImport 入口必须清除删除标记，被删的 API 才能恢复")
        void testBatchImportClearsDeletedFlag() {
            doNothing().when(modulesService).alignConnectionWithDataSource(any(ModulesDto.class));
            doNothing().when(modulesService).handleGroupImportModuleMode(eq(moduleDto), eq(user), any());

            modulesService.batchImport(Collections.singletonList(moduleDto), user,
                    com.tapdata.tm.commons.task.dto.ImportModeEnum.GROUP_IMPORT, new HashMap<>(), new HashMap<>());

            assertEquals(Boolean.FALSE, moduleDto.getIsDeleted(),
                    "导入被删除的 API 时必须清除删除标记，否则它依然不可见");
        }
    }

    @Nested
    @DisplayName("Method readSslPasswordIfNeed Test")
    class ReadSslPasswordIfNeedTest {

        @Test
        @DisplayName("ssl is null, should return directly without setting sslPass")
        void testSslIsNull() {
            ModulesService service = spy(modulesService);
            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setSsl(null);
            Map<String, Object> config = new HashMap<>();
            config.put("sslPass", "test-ssl-password");
            dto.setConfig(config);

            doCallRealMethod().when(service).readSslPasswordIfNeed(dto);
            service.readSslPasswordIfNeed(dto);

            assertNull(dto.getSslPass());
        }

        @Test
        @DisplayName("ssl is false, should return directly without setting sslPass")
        void testSslIsFalse() {
            ModulesService service = spy(modulesService);
            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setSsl(false);
            Map<String, Object> config = new HashMap<>();
            config.put("sslPass", "test-ssl-password");
            dto.setConfig(config);

            doCallRealMethod().when(service).readSslPasswordIfNeed(dto);
            service.readSslPasswordIfNeed(dto);

            assertNull(dto.getSslPass());
        }

        @Test
        @DisplayName("ssl is true but config is null, should return directly without setting sslPass")
        void testConfigIsNull() {
            ModulesService service = spy(modulesService);
            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setSsl(true);
            dto.setConfig(null);

            doCallRealMethod().when(service).readSslPasswordIfNeed(dto);
            service.readSslPasswordIfNeed(dto);

            assertNull(dto.getSslPass());
        }

        @Test
        @DisplayName("ssl is true but config is empty, should return directly without setting sslPass")
        void testConfigIsEmpty() {
            ModulesService service = spy(modulesService);
            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setSsl(true);
            dto.setConfig(new HashMap<>());

            doCallRealMethod().when(service).readSslPasswordIfNeed(dto);
            service.readSslPasswordIfNeed(dto);

            assertNull(dto.getSslPass());
        }

        @Test
        @DisplayName("ssl is true, config has no sslPass key, should return directly without setting sslPass")
        void testNoSslPassInConfig() {
            ModulesService service = spy(modulesService);
            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setSsl(true);
            Map<String, Object> config = new HashMap<>();
            config.put("host", "localhost");
            config.put("port", 3306);
            dto.setConfig(config);

            doCallRealMethod().when(service).readSslPasswordIfNeed(dto);
            service.readSslPasswordIfNeed(dto);

            assertNull(dto.getSslPass());
        }

        @Test
        @DisplayName("ssl is true, config has sslPass but value is null, should return directly without setting sslPass")
        void testSslPassValueIsNull() {
            ModulesService service = spy(modulesService);
            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setSsl(true);
            Map<String, Object> config = new HashMap<>();
            config.put("sslPass", null);
            dto.setConfig(config);

            doCallRealMethod().when(service).readSslPasswordIfNeed(dto);
            service.readSslPasswordIfNeed(dto);

            assertNull(dto.getSslPass());
        }

        @Test
        @DisplayName("ssl is true, config has sslPass but it's empty string, should not set sslPass")
        void testSslPassIsEmptyString() {
            ModulesService service = spy(modulesService);
            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setSsl(true);
            Map<String, Object> config = new HashMap<>();
            config.put("sslPass", "");
            dto.setConfig(config);

            doCallRealMethod().when(service).readSslPasswordIfNeed(dto);
            service.readSslPasswordIfNeed(dto);

            assertNull(dto.getSslPass());
        }

        @Test
        @DisplayName("ssl is true, config has sslPass but it's blank string (whitespace), should not set sslPass")
        void testSslPassIsBlankString() {
            ModulesService service = spy(modulesService);
            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setSsl(true);
            Map<String, Object> config = new HashMap<>();
            config.put("sslPass", "   ");
            dto.setConfig(config);

            doCallRealMethod().when(service).readSslPasswordIfNeed(dto);
            service.readSslPasswordIfNeed(dto);

            assertNull(dto.getSslPass());
        }

        @Test
        @DisplayName("ssl is true, config has valid sslPass string, should set sslPass to dto")
        void testValidSslPassString() {
            ModulesService service = spy(modulesService);
            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setSsl(true);
            Map<String, Object> config = new HashMap<>();
            String expectedSslPass = "my-secure-ssl-password-123";
            config.put("sslPass", expectedSslPass);
            dto.setConfig(config);

            doCallRealMethod().when(service).readSslPasswordIfNeed(dto);
            service.readSslPasswordIfNeed(dto);

            assertEquals(expectedSslPass, dto.getSslPass());
        }

        @Test
        @DisplayName("ssl is true, config has sslPass with non-String type (Integer), should convert via String.valueOf and set")
        void testSslPassIsIntegerType() {
            ModulesService service = spy(modulesService);
            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setSsl(true);
            Map<String, Object> config = new HashMap<>();
            Integer sslPassInt = 123456;
            config.put("sslPass", sslPassInt);
            dto.setConfig(config);

            doCallRealMethod().when(service).readSslPasswordIfNeed(dto);
            service.readSslPasswordIfNeed(dto);

            assertEquals(String.valueOf(sslPassInt), dto.getSslPass());
        }

        @Test
        @DisplayName("ssl is true, config has sslPass with leading/trailing spaces, should set as-is (only blank check skips)")
        void testSslPassWithLeadingTrailingSpaces() {
            ModulesService service = spy(modulesService);
            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setSsl(true);
            Map<String, Object> config = new HashMap<>();
            String sslPassWithSpaces = "  password  ";
            config.put("sslPass", sslPassWithSpaces);
            dto.setConfig(config);

            doCallRealMethod().when(service).readSslPasswordIfNeed(dto);
            service.readSslPasswordIfNeed(dto);

            assertEquals(sslPassWithSpaces, dto.getSslPass());
        }
    }
}
