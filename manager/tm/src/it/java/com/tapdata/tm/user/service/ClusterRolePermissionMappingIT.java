package com.tapdata.tm.user.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.Permission.entity.PermissionEntity;
import com.tapdata.tm.Permission.service.PermissionService;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.init.PatchVersion;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.roleMapping.dto.PrincipleType;
import com.tapdata.tm.roleMapping.dto.RoleMappingDto;
import com.tapdata.tm.roleMapping.service.RoleMappingService;
import com.tapdata.tm.user.dto.UpdatePermissionRoleMappingDto;
import com.tapdata.tm.user.repository.UserRepository;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * L2: real {@link UserServiceImpl#updatePermissionRoleMapping} linkage over the 4.26-1 cluster permission seed.
 */
@Timeout(10)
class ClusterRolePermissionMappingIT {
    private static final String SEED_VERSION = "4.26-1";
    private static final String ADMIN_ROLE = "5b9a0a383fcba02649524bf1";
    private static final String DEFAULT_USER_ROLE = "5d31ae1ab953565ded04badd";
    private static final String SYSTEM_MGMT = "v2_system-management";
    private static final String CLUSTER_VIEW = DataPermissionEnumsName.V2_CLUSTER_MANAGEMENT;
    private static final String CLUSTER_OP = DataPermissionEnumsName.V2_CLUSTER_MANAGEMENT_OPERATION;
    private static final String ADVANCED_FEATURES = "v2_advanced_features";
    private static final String REBALANCE_VIEW = DataPermissionEnumsName.V2_TASK_REBALANCE;
    private static final String REBALANCE_EDIT = DataPermissionEnumsName.V2_TASK_REBALANCE_EDIT;

    private GenericApplicationContext context;
    private UserServiceImpl service;
    private final List<PermissionEntity> permissions = new ArrayList<>();
    private final List<RoleMappingDto> mappings = new ArrayList<>();
    private final ObjectId roleId = new ObjectId();
    private final UserDetail admin = new UserDetail("admin", "customer", "admin", "unused", List.of());

    @BeforeEach
    void setUp() throws IOException {
        loadSeed();
        PermissionService permissionService = mock(PermissionService.class);
        when(permissionService.find(any(Filter.class))).thenAnswer(i -> {
            Map<String, Object> where = i.<Filter>getArgument(0).getWhere();
            return permissions.stream().filter(p -> matches(where, field(p))).collect(Collectors.toList());
        });
        RoleMappingService roleMappingService = mock(RoleMappingService.class);
        when(roleMappingService.findAll(any(Query.class))).thenAnswer(i -> mappingsMatching(i.getArgument(0)));
        when(roleMappingService.count(any(Query.class))).thenAnswer(i -> (long) mappingsMatching(i.getArgument(0)).size());
        when(roleMappingService.deleteAll(any(Query.class))).thenAnswer(i -> {
            List<RoleMappingDto> removed = mappingsMatching(i.getArgument(0));
            mappings.removeAll(removed);
            return (long) removed.size();
        });
        when(roleMappingService.save(anyList(), any(UserDetail.class))).thenAnswer(i -> {
            List<RoleMappingDto> saved = i.getArgument(0);
            mappings.addAll(saved);
            return saved;
        });

        context = new GenericApplicationContext();
        context.registerBean(UserServiceImpl.class, () -> {
            UserServiceImpl impl = new UserServiceImpl(mock(UserRepository.class));
            ReflectionTestUtils.setField(impl, "permissionService", permissionService);
            ReflectionTestUtils.setField(impl, "roleMappingService", roleMappingService);
            return impl;
        });
        context.refresh();
        service = context.getBean(UserServiceImpl.class);
    }

    @AfterEach
    void tearDown() {
        context.close();
        permissions.clear();
        mappings.clear();
    }

    @Test
    @DisplayName("TAP-13390 4.26-1 种子：版本 >= 4.26-1，新增集群操作权限挂在集群管理下且仅默认授予内置 admin 角色")
    void should_seed_cluster_operation_only_for_admin() throws IOException {
        String version = readText("init/idaas/version").trim();
        assertThat(PatchVersion.valueOf(version)).isGreaterThanOrEqualTo(PatchVersion.valueOf(SEED_VERSION));

        JsonNode seed = new ObjectMapper().readTree(readText("init/idaas/" + SEED_VERSION + ".json"));
        Set<String> grantedRoles = new HashSet<>();
        JsonNode opPerm = null;
        for (JsonNode block : seed) {
            for (JsonNode update : block.get("updates")) {
                assertThat(update.get("upsert").asBoolean()).isTrue();
                JsonNode set = update.get("u").get("$set");
                if ("Permission".equals(block.path("update").asText()) && CLUSTER_OP.equals(set.path("name").asText())) {
                    opPerm = set;
                } else if ("RoleMapping".equals(block.path("update").asText())
                        && CLUSTER_OP.equals(set.path("principalId").asText())) {
                    grantedRoles.add(set.path("roleId").path("$oid").asText());
                }
            }
        }
        assertThat(opPerm).isNotNull();
        assertThat(opPerm.path("parentId").asText()).isEqualTo(CLUSTER_VIEW);
        assertThat(opPerm.path("version").asText()).isEqualTo("v2");
        assertThat(opPerm.path("resources").get(0).path("type").asText()).isEqualTo("button");
        assertThat(opPerm.path("resources").get(0).path("code").asText()).isEqualTo(CLUSTER_OP);
        assertThat(grantedRoles).containsExactly(ADMIN_ROLE);
        assertThat(grantedRoles).doesNotContain(DEFAULT_USER_ROLE);
    }

    @Test
    @DisplayName("TAP-13390 仅勾选集群管理查看：只授予查看与系统管理菜单，不自动授予集群操作权")
    void should_not_grant_operation_when_only_cluster_view_added() {
        service.updatePermissionRoleMapping(update(List.of(CLUSTER_VIEW), List.of()), admin);

        assertThat(granted()).containsExactlyInAnyOrder(CLUSTER_VIEW, SYSTEM_MGMT);
    }

    @Test
    @DisplayName("TAP-13390 单独取消集群操作权：保留集群查看与系统管理菜单")
    void should_keep_cluster_view_when_only_operation_removed() {
        grant(SYSTEM_MGMT, CLUSTER_VIEW, CLUSTER_OP);

        service.updatePermissionRoleMapping(update(List.of(), List.of(CLUSTER_OP)), admin);

        assertThat(granted()).containsExactlyInAnyOrder(CLUSTER_VIEW, SYSTEM_MGMT);
    }

    @Test
    @DisplayName("TAP-13390 显式勾选集群操作权：同时授予集群操作权及其父级集群查看权")
    void should_grant_operation_and_view_when_operation_explicitly_added() {
        service.updatePermissionRoleMapping(update(List.of(CLUSTER_OP), List.of()), admin);

        assertThat(granted()).containsExactlyInAnyOrder(CLUSTER_OP, CLUSTER_VIEW);
    }

    @Test
    @DisplayName("TAP-13390 取消集群查看权：连带删除集群操作权，顶级系统管理菜单按既有 topPermissionCodes 约定保留")
    void should_remove_operation_when_cluster_view_removed() {
        grant(SYSTEM_MGMT, CLUSTER_VIEW, CLUSTER_OP);

        service.updatePermissionRoleMapping(update(List.of(), List.of(CLUSTER_VIEW)), admin);

        assertThat(granted()).containsExactly(SYSTEM_MGMT);
    }

    @Test
    @DisplayName("TAP-13390 仅勾选任务均衡查看：只授予查看与高级功能菜单，不自动授予任务均衡编辑权")
    void should_not_grant_rebalance_edit_when_only_rebalance_view_added() {
        service.updatePermissionRoleMapping(update(List.of(REBALANCE_VIEW), List.of()), admin);

        assertThat(granted()).containsExactlyInAnyOrder(REBALANCE_VIEW, ADVANCED_FEATURES);
    }

    @Test
    @DisplayName("TAP-13390 单独取消任务均衡编辑权：保留任务均衡查看与高级功能菜单")
    void should_keep_rebalance_view_when_only_rebalance_edit_removed() {
        grant(ADVANCED_FEATURES, REBALANCE_VIEW, REBALANCE_EDIT);

        service.updatePermissionRoleMapping(update(List.of(), List.of(REBALANCE_EDIT)), admin);

        assertThat(granted()).containsExactlyInAnyOrder(REBALANCE_VIEW, ADVANCED_FEATURES);
    }

    @Test
    @DisplayName("TAP-13390 取消任务均衡查看权：连带删除任务均衡编辑权，高级功能菜单保留")
    void should_remove_rebalance_edit_when_rebalance_view_removed() {
        grant(ADVANCED_FEATURES, REBALANCE_VIEW, REBALANCE_EDIT);

        service.updatePermissionRoleMapping(update(List.of(), List.of(REBALANCE_VIEW)), admin);

        assertThat(granted()).containsExactly(ADVANCED_FEATURES);
    }

    private UpdatePermissionRoleMappingDto update(List<String> adds, List<String> deletes) {
        UpdatePermissionRoleMappingDto dto = new UpdatePermissionRoleMappingDto();
        dto.setAdds(adds.stream().map(this::mapping).collect(Collectors.toList()));
        dto.setDeletes(deletes.stream().map(this::mapping).collect(Collectors.toList()));
        return dto;
    }

    private RoleMappingDto mapping(String code) {
        return new RoleMappingDto(PrincipleType.PERMISSION.getValue(), code, roleId);
    }

    private void grant(String... codes) {
        for (String code : codes) {
            mappings.add(mapping(code));
        }
    }

    private Set<String> granted() {
        return mappings.stream().filter(m -> roleId.equals(m.getRoleId()))
                .map(RoleMappingDto::getPrincipalId).collect(Collectors.toSet());
    }

    private void loadSeed() throws IOException {
        PermissionEntity sysMgmt = new PermissionEntity();
        sysMgmt.setName(SYSTEM_MGMT);
        sysMgmt.setParentId("");
        permissions.add(sysMgmt);

        PermissionEntity clusterView = new PermissionEntity();
        clusterView.setName(CLUSTER_VIEW);
        clusterView.setParentId(SYSTEM_MGMT);
        permissions.add(clusterView);

        PermissionEntity advFeatures = new PermissionEntity();
        advFeatures.setName(ADVANCED_FEATURES);
        advFeatures.setParentId("");
        permissions.add(advFeatures);

        loadPermissionSeed("init/idaas/4.20-1.json");
        loadPermissionSeed("init/idaas/" + SEED_VERSION + ".json");
        assertThat(permissions).extracting(PermissionEntity::getName)
                .contains(SYSTEM_MGMT, CLUSTER_VIEW, CLUSTER_OP, ADVANCED_FEATURES, REBALANCE_VIEW, REBALANCE_EDIT);
    }

    private void loadPermissionSeed(String resourcePath) throws IOException {
        JsonNode seed = new ObjectMapper().readTree(readText(resourcePath));
        for (JsonNode block : seed) {
            if (!"Permission".equals(block.path("update").asText())) {
                continue;
            }
            for (JsonNode update : block.get("updates")) {
                JsonNode set = update.get("u").get("$set");
                PermissionEntity entity = new PermissionEntity();
                entity.setName(set.get("name").asText());
                entity.setParentId(set.get("parentId").asText());
                permissions.add(entity);
            }
        }
    }

    private static String readText(String path) throws IOException {
        try (InputStream in = new ClassPathResource(path).getInputStream()) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private List<RoleMappingDto> mappingsMatching(Query query) {
        Document filter = query.getQueryObject();
        return mappings.stream().filter(m -> matches(filter, key -> switch (key) {
            case "roleId" -> m.getRoleId();
            case "principalId" -> m.getPrincipalId();
            case "principalType" -> m.getPrincipalType();
            default -> throw new IllegalArgumentException("unexpected role mapping field " + key);
        })).collect(Collectors.toList());
    }

    private static java.util.function.Function<String, Object> field(PermissionEntity p) {
        return key -> switch (key) {
            case "name" -> p.getName();
            case "parentId" -> p.getParentId();
            default -> throw new IllegalArgumentException("unexpected permission field " + key);
        };
    }

    @SuppressWarnings("unchecked")
    private static boolean matches(Map<String, Object> filter, java.util.function.Function<String, Object> doc) {
        for (Map.Entry<String, Object> e : filter.entrySet()) {
            String key = e.getKey();
            Object cond = e.getValue();
            boolean ok;
            if ("$or".equals(key)) {
                ok = ((Collection<Map<String, Object>>) cond).stream().anyMatch(c -> matches(c, doc));
            } else if ("$and".equals(key)) {
                ok = ((Collection<Map<String, Object>>) cond).stream().allMatch(c -> matches(c, doc));
            } else if (cond instanceof Map<?, ?> ops && ops.keySet().stream().allMatch(k -> String.valueOf(k).startsWith("$"))) {
                Object value = doc.apply(key);
                ok = ((Map<String, Object>) ops).entrySet().stream().allMatch(op -> operator(op.getKey(), op.getValue()).test(value));
            } else {
                ok = same(doc.apply(key), cond);
            }
            if (!ok) {
                return false;
            }
        }
        return true;
    }

    private static Predicate<Object> operator(String op, Object arg) {
        return switch (op) {
            case "$in" -> v -> ((Collection<?>) arg).stream().anyMatch(a -> same(v, a));
            case "$ne" -> v -> !same(v, arg);
            case "$exists" -> v -> Boolean.TRUE.equals(arg) == (v != null);
            default -> throw new IllegalArgumentException("unsupported operator " + op);
        };
    }

    private static boolean same(Object actual, Object expected) {
        Object a = actual instanceof Enum<?> en ? en.name() : actual;
        Object b = expected instanceof Enum<?> en ? en.name() : expected;
        return Objects.equals(a, b);
    }
}
