package com.tapdata.tm.group;

import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.group.dto.GitOperationStep;
import com.tapdata.tm.group.dto.GroupGitInfoDto;
import com.tapdata.tm.group.dto.GroupInfoDto;
import com.tapdata.tm.group.dto.GroupInfoRecordDetail;
import com.tapdata.tm.group.dto.GroupInfoRecordDto;
import com.tapdata.tm.group.service.GroupInfoService;
import com.tapdata.tm.group.service.git.GitBaseService;
import com.tapdata.tm.group.service.git.GitHubService;
import com.tapdata.tm.group.service.git.GitService;
import com.tapdata.tm.group.service.git.GitServiceRouter;
import com.tapdata.tm.group.service.git.GitTag;
import com.tapdata.tm.group.service.transfer.GitGroupTransferStrategy;
import com.tapdata.tm.group.service.transfer.GroupExportRequest;
import com.tapdata.tm.group.service.transfer.GroupTransferType;
import com.tapdata.tm.group.vo.ExportGroupRequest;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.IDataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionDataTypeEnums;
import com.tapdata.tm.permissions.constants.DataPermissionMenuEnums;
import com.tapdata.tm.task.bean.TaskUpAndLoadDto;
import io.tapdata.testsupport.annotation.ReleaseOnly;
import io.tapdata.testsupport.stub.InProcessHttpMockServer;
import io.tapdata.testsupport.stub.LocalGitRepoFixture;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.api.Status;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.kohsuke.github.HttpConnector;
import org.kohsuke.github.extras.ImpatientHttpConnector;
import org.mockito.MockedConstruction;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.File;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

@ReleaseOnly
@Tag("tm-l2")
@DisplayName("TM-04.3 工程包 GitOps 仓库同步（建分支、提交、打 Tag、PR） (L1+L2)")
class GroupInfoGitOpsCrossComponentIT extends AbstractTmIntegrationTest {

    @Autowired
    private GroupInfoService groupInfoService;

    @Autowired
    private GitServiceRouter gitServiceRouter;

    @Autowired
    private GitHubService gitHubService;

    @Autowired
    private GitGroupTransferStrategy gitGroupTransferStrategy;

    @TempDir
    Path tempDir;

    private final List<String> touchedUserIds = new ArrayList<>();
    private final List<Object> extraGroupIds = new ArrayList<>();
    private final List<Object> extraRecordIds = new ArrayList<>();

    @BeforeEach
    void setupProfile() {
        seed.forceBuildProfile("DAAS");
    }

    @AfterEach
    void cleanup() {
        for (String uid : touchedUserIds) {
            Stage9ATm04Support.deleteByUserId(mongoTemplate, Stage9ATm04Support.COLL_GROUP_INFO, uid);
            Stage9ATm04Support.deleteByUserId(mongoTemplate, Stage9ATm04Support.COLL_GROUP_INFO_RECORD, uid);
            Stage9ATm04Support.deleteByUserId(mongoTemplate, TmTestData.COLL_CONNECTIONS, uid);
            Stage9ATm04Support.deleteByUserId(mongoTemplate, TmTestData.COLL_TASK, uid);
        }
        Stage9ATm04Support.deleteByIdList(mongoTemplate, Stage9ATm04Support.COLL_GROUP_INFO, extraGroupIds);
        Stage9ATm04Support.deleteByIdList(mongoTemplate, Stage9ATm04Support.COLL_GROUP_INFO_RECORD, extraRecordIds);
        Stage9ATm04Support.cleanupAuditByUsers(mongoTemplate, touchedUserIds);
        touchedUserIds.clear();
        extraGroupIds.clear();
        extraRecordIds.clear();
    }

    private UserDetail newAdmin(String tag) {
        UserDetail user = seed.seedAdminUser("ext-git-" + tag + "-" + Stage9ATm04Support.shortTag());
        touchedUserIds.add(user.getUserId());
        return user;
    }

    private GroupGitInfoDto gitInfo(String repoUrl, String branch, String token) {
        GroupGitInfoDto dto = new GroupGitInfoDto();
        dto.setRepoUrl(repoUrl);
        dto.setBranch(branch);
        dto.setToken(token);
        return dto;
    }

    private InProcessHttpMockServer.ResponseSpec jsonResponse(int status, String body) {
        return InProcessHttpMockServer.ResponseSpec.json(status, body);
    }

    private MockedConstruction<ImpatientHttpConnector> redirectGitHubToMock(
            InProcessHttpMockServer mock,
            AtomicReference<String> capturedEndpoint,
            AtomicReference<String> capturedToken) {
        return mockConstruction(ImpatientHttpConnector.class,
                (connector, ctx) -> when(connector.connect(any(java.net.URL.class))).thenAnswer(inv -> {
                    java.net.URL originalUrl = inv.getArgument(0);
                    String full = originalUrl.toString();
                    int apiIdx = full.indexOf("/api/v3");
                    String base = apiIdx >= 0 ? full.substring(0, apiIdx + "/api/v3".length()) : (originalUrl.getProtocol() + "://" + originalUrl.getHost());
                    capturedEndpoint.set(base);
                    String pathAndQuery = originalUrl.getFile();
                    java.net.URL rewritten = java.net.URI.create(mock.baseUrl() + pathAndQuery).toURL();
                    java.net.HttpURLConnection conn = HttpConnector.DEFAULT.connect(rewritten);
                    return new java.net.HttpURLConnection(rewritten) {
                        @Override public void disconnect() { conn.disconnect(); }
                        @Override public boolean usingProxy() { return conn.usingProxy(); }
                        @Override public void connect() throws java.io.IOException { conn.connect(); }
                        @Override public void setRequestProperty(String key, String value) {
                            if ("Authorization".equalsIgnoreCase(key) && value != null) {
                                capturedToken.set(value.replaceFirst("(?i)^(token|bearer)\\s+", ""));
                            }
                            conn.setRequestProperty(key, value);
                        }
                        @Override public void addRequestProperty(String key, String value) { conn.addRequestProperty(key, value); }
                        @Override public String getRequestProperty(String key) { return conn.getRequestProperty(key); }
                        @Override public Map<String, List<String>> getRequestProperties() { return conn.getRequestProperties(); }
                        @Override public void setRequestMethod(String method) throws java.net.ProtocolException { conn.setRequestMethod(method); }
                        @Override public String getRequestMethod() { return conn.getRequestMethod(); }
                        @Override public void setDoOutput(boolean dooutput) { conn.setDoOutput(dooutput); }
                        @Override public void setDoInput(boolean doinput) { conn.setDoInput(doinput); }
                        @Override public void setUseCaches(boolean usecaches) { conn.setUseCaches(usecaches); }
                        @Override public void setConnectTimeout(int timeout) { conn.setConnectTimeout(timeout); }
                        @Override public void setReadTimeout(int timeout) { conn.setReadTimeout(timeout); }
                        @Override public void setInstanceFollowRedirects(boolean follow) { conn.setInstanceFollowRedirects(follow); }
                        @Override public java.io.OutputStream getOutputStream() throws java.io.IOException { return conn.getOutputStream(); }
                        @Override public java.io.InputStream getInputStream() throws java.io.IOException { return conn.getInputStream(); }
                        @Override public java.io.InputStream getErrorStream() { return conn.getErrorStream(); }
                        @Override public int getResponseCode() throws java.io.IOException { return conn.getResponseCode(); }
                        @Override public String getResponseMessage() throws java.io.IOException { return conn.getResponseMessage(); }
                        @Override public String getHeaderField(String name) { return conn.getHeaderField(name); }
                        @Override public String getHeaderField(int n) { return conn.getHeaderField(n); }
                        @Override public String getHeaderFieldKey(int n) { return conn.getHeaderFieldKey(n); }
                        @Override public Map<String, List<String>> getHeaderFields() { return conn.getHeaderFields(); }
                        @Override public String getContentType() { return conn.getContentType(); }
                        @Override public int getContentLength() { return conn.getContentLength(); }
                        @Override public long getContentLengthLong() { return conn.getContentLengthLong(); }
                    };
                }));
    }

    private AutoCloseable denyProjectExportPermissionIfOss() {
        if (isEnterpriseRuntime()) {
            return () -> {};
        }
        IDataPermissionHelper original = (IDataPermissionHelper) ReflectionTestUtils.getField(
                DataPermissionHelper.class, "iDataPermissionHelper");
        IDataPermissionHelper delegate = new IDataPermissionHelper() {
            @Override
            public Set<String> mergeActions(Set<String> actions, Set<String> roleIds,
                                            List<com.tapdata.tm.commons.base.DataPermissionAction> permissionItems) {
                return original.mergeActions(actions, roleIds, permissionItems);
            }

            @Override
            public boolean setFilterConditions(boolean need2SetFilter,
                                               org.springframework.data.mongodb.core.query.Query query,
                                               UserDetail userDetail) {
                return original.setFilterConditions(need2SetFilter, query, userDetail);
            }

            @Override
            public <E extends com.tapdata.tm.base.entity.BaseEntity, D extends com.tapdata.tm.commons.base.dto.BaseDto> void convert(E entity, D dto) {
                original.convert(entity, dto);
            }

            @Override
            public void cleanAuthOfRoleDelete(Set<String> roleIds) {
                original.cleanAuthOfRoleDelete(roleIds);
            }

            @Override
            public <T> T check(UserDetail userDetail,
                               DataPermissionMenuEnums menuEnums,
                               DataPermissionActionEnums actionEnums,
                               DataPermissionDataTypeEnums dataTypeEnums,
                               String id,
                               Supplier<T> supplier,
                               Supplier<T> noAuthSupplier) {
                if (menuEnums == DataPermissionMenuEnums.ProjectImportAndExport && actionEnums == DataPermissionActionEnums.View) {
                    return noAuthSupplier.get();
                }
                return supplier.get();
            }

            @Override
            public <T, D extends com.tapdata.tm.commons.base.dto.BaseDto> T checkOfQuery(UserDetail userDetail,
                                                                                         DataPermissionDataTypeEnums dataTypeEnums,
                                                                                         DataPermissionActionEnums actionEnums,
                                                                                         Supplier<D> querySupplier,
                                                                                         Function<D, DataPermissionMenuEnums> menuEnumsFun,
                                                                                         Supplier<T> supplier,
                                                                                         Supplier<T> unAuthSupplier) {
                return original.checkOfQuery(userDetail, dataTypeEnums, actionEnums, querySupplier, menuEnumsFun, supplier, unAuthSupplier);
            }

            @Override
            public String signEncode(String currentId, String parentId) {
                return original.signEncode(currentId, parentId);
            }

            @Override
            public String signDecode(jakarta.servlet.http.HttpServletRequest request, String id) {
                return original.signDecode(request, id);
            }
        };
        new DataPermissionHelper(delegate);
        return () -> new DataPermissionHelper(original);
    }

    private GitService unwrappedSpyGitService() {
        return spy((GitService) org.springframework.test.util.AopTestUtils.getUltimateTargetObject(gitHubService));
    }

    @Test
    @DisplayName("TM-04.3-01 Git URL 校验规范化、导出权限拦截与并发导出锁/僵尸超时自愈")
    void shouldValidateGitUrlEnforceExportPermissionAndHealStaleExportLock() throws Exception {
        UserDetail admin = newAdmin("04301");
        String token = seed.seedAccessToken(admin);

        // 非法 repoUrl 拦截
        for (String badUrl : List.of("", "http://example.com/org/repo.git", "git@example.com:org/repo.git")) {
            HttpResponse<String> bad = httpPostJson("/api/groupInfo",
                    Stage9ATm04Support.toJson(Map.of("name", seed.uniqueName("bad-git"), "gitInfo", Map.of("repoUrl", badUrl))),
                    bearerHeaders(token));
            assertEquals("Group.GitInfo.RepoUrl.FormatError", Stage9ATm04Support.extractCode(bad));
        }

        // 缺 .git 自动补齐
        var savedNode = Stage9ATm04Support.assertHttpOk(
                httpPostJson("/api/groupInfo",
                        Stage9ATm04Support.toJson(Map.of("name", seed.uniqueName("good-git"), "gitInfo", Map.of("repoUrl", "https://git.example.com/acme/demo", "branch", "main"))),
                        bearerHeaders(token)),
                "自动补齐 .git");
        String groupId = savedNode.path("id").asText();
        extraGroupIds.add(new ObjectId(groupId));
        assertEquals("https://git.example.com/acme/demo.git", savedNode.path("gitInfo").path("repoUrl").asText());

        // 无权限普通用户调用 /batch/load/git 被拒（Enterprise 走真实 RBAC，OSS 仅挂载模拟动作检查）
        UserDetail noPermUser = seed.seedRegularUser("ext-git-noperm-" + Stage9ATm04Support.shortTag());
        touchedUserIds.add(noPermUser.getUserId());
        String noPermToken = seed.seedAccessToken(noPermUser);
        try (AutoCloseable ignored = denyProjectExportPermissionIfOss()) {
            HttpResponse<String> denied = httpPostJson("/api/groupInfo/batch/load/git",
                    Stage9ATm04Support.toJson(Map.of("groupIds", List.of(groupId), "groupTransferType", "GIT")),
                    bearerHeaders(noPermToken));
            assertEquals("insufficient.permissions", Stage9ATm04Support.extractCode(denied));
        }

        // 窗口内存在 exporting 的 GIT 记录 -> 抛 GroupInfo.Export.InProgress
        ObjectId activeRecId = new ObjectId();
        mongoTemplate.getCollection(Stage9ATm04Support.COLL_GROUP_INFO_RECORD).insertOne(new Document("_id", activeRecId)
                .append("type", "export")
                .append("status", "exporting")
                .append("groupTransferType", "GIT")
                .append("operationTime", new Date())
                .append("details", List.of(new Document("groupId", groupId).append("groupName", "demo-grp")))
                .append("user_id", admin.getUserId())
                .append("customId", admin.getCustomerId()));
        extraRecordIds.add(activeRecId);

        HttpResponse<String> lockedResp = httpPostJson("/api/groupInfo/batch/load/git",
                Stage9ATm04Support.toJson(Map.of("groupIds", List.of(groupId), "groupTransferType", "GIT")),
                bearerHeaders(token));
        assertEquals("GroupInfo.Export.InProgress", Stage9ATm04Support.extractCode(lockedResp));

        // 回拨超过 60 分钟 -> 僵尸记录自愈翻为 failed 并放行检查
        seed.backdateField(Stage9ATm04Support.COLL_GROUP_INFO_RECORD, activeRecId, "operationTime", Duration.ofMinutes(120));
        Stage9ATm04Support.invokeDeclared(
                groupInfoService,
                "checkExportingGroups",
                new Class<?>[]{List.class, UserDetail.class},
                List.of(groupId),
                admin);
        assertEquals("failed", seed.findDocById(Stage9ATm04Support.COLL_GROUP_INFO_RECORD, activeRecId).getString("status"));
    }

    @Test
    @DisplayName("TM-04.3-02 Git 导出强制脱敏不可绕过、剥离 gitInfo.token 防泄漏与 lastestTagName 校验")
    void shouldForceMaskSecretsStripGitTokenAndValidateLastestTagName() throws Exception {
        UserDetail admin = newAdmin("04302");
        String token = seed.seedAccessToken(admin);
        String secretToken = "ghp_TopSecretGitToken998877";
        String connPwd = "GitConnPwd#02";
        String hash = "mysql-git-" + Stage9ATm04Support.shortTag();
        Stage9ATm04Support.seedPdkDefinition(seed, "mysql", hash, "Mysql", "1.0.0", "GA", List.of("All"), Stage9ATm04Support.mysqlPasswordProperties());
        ObjectId connId = seed.seedConnection(seed.uniqueName("git-conn"), "Mysql", hash,
                Map.of("host", "10.0.0.9", "password", connPwd), admin);
        ObjectId taskId = seed.seedMigrateTask(seed.uniqueName("git-task"), "edit", connId, connId, List.of("t1"), admin);
        ObjectId grpId = Stage9ATm04Support.seedGroupDoc(seed, seed.uniqueName("grp-mask"),
                List.of(new Document("id", taskId.toHexString()).append("type", "MIGRATE_TASK")),
                new Document("repoUrl", "https://git.example.com/acme/repo.git").append("branch", "main").append("token", secretToken),
                admin);

        // 经真实 /api/groupInfo/batch/load/git 传 removeSensitiveData=false，验证强制脱敏与 MASK_FORCED_MESSAGE 落库
        AtomicReference<GroupExportRequest> capturedReq = new AtomicReference<>();
        com.tapdata.tm.group.service.transfer.GroupTransferStrategy capturingStrategy =
                new com.tapdata.tm.group.service.transfer.GroupTransferStrategy() {
                    @Override public GroupTransferType getType() { return GroupTransferType.GIT; }
                    @Override public void exportGroups(GroupExportRequest request) { capturedReq.set(request); }
                    @Override public Map<String, List<TaskUpAndLoadDto>> parseImportPayloads(Object resource) { return Map.of(); }
                    @Override public ObjectId importGroups(com.tapdata.tm.group.service.transfer.GroupImportRequest request) { return null; }
                };
        var fakeRegistry = mock(com.tapdata.tm.group.service.transfer.GroupTransferStrategyRegistry.class);
        when(fakeRegistry.getStrategy(GroupTransferType.GIT)).thenReturn(capturingStrategy);
        try (AutoCloseable ignored = Stage9ATm04Support.replaceField(groupInfoService, "transferStrategyRegistry", fakeRegistry)) {
            Stage9ATm04Support.assertHttpOk(
                    httpPostJson("/api/groupInfo/batch/load/git",
                            Stage9ATm04Support.toJson(Map.of(
                                    "groupIds", List.of(grpId.toHexString()),
                                    "groupTransferType", "GIT",
                                    "removeSensitiveData", false,
                                    "gitBranchName", "force-mask-br")),
                            bearerHeaders(token)),
                    "GIT 强制脱敏导出");
            awaitUntil(Duration.ofSeconds(10), () -> {
                Document rec = mongoTemplate.getCollection(Stage9ATm04Support.COLL_GROUP_INFO_RECORD)
                        .find(new Document("groupTransferType", "GIT").append("user_id", admin.getUserId())).first();
                return rec != null && "completed".equals(rec.getString("status"));
            }, "等待 GIT 强制脱敏导出完成");
            assertNotNull(capturedReq.get());
            StringBuilder allContents = new StringBuilder();
            capturedReq.get().getContents().values().forEach(b -> allContents.append(new String(b, StandardCharsets.UTF_8)));
            ItAssertions.assertNoSecretLeaked(allContents.toString(), connPwd, secretToken);
            Document rec = mongoTemplate.getCollection(Stage9ATm04Support.COLL_GROUP_INFO_RECORD)
                    .find(new Document("groupTransferType", "GIT").append("user_id", admin.getUserId())).first();
            assertNotNull(rec);
            assertTrue(String.valueOf(rec.getString("message")).contains("always masks them"),
                    "强制脱敏覆盖入参时应写入 MASK_FORCED_MESSAGE，实际=" + rec.getString("message"));
        }

        GroupInfoDto original = groupInfoService.findById(grpId, admin);
        @SuppressWarnings("unchecked")
        List<TaskUpAndLoadDto> payload = (List<TaskUpAndLoadDto>) Stage9ATm04Support.invokeDeclared(
                groupInfoService, "buildGroupInfoPayload", new Class<?>[]{List.class, Map.class}, List.of(original), Map.of());
        assertNotNull(payload);
        ItAssertions.assertNoSecretLeaked(payload.get(0).getJson(), secretToken);
        assertEquals(secretToken, original.getGitInfo().getToken(), "不得破坏内存原对象 token");

        assertThrows(IllegalArgumentException.class, () -> groupInfoService.lastestTagName(new ObjectId().toHexString()));
        ObjectId noGitGrp = Stage9ATm04Support.seedGroupDoc(seed, seed.uniqueName("no-git"), List.of(), null, admin);
        assertThrows(IllegalArgumentException.class, () -> groupInfoService.lastestTagName(noGitGrp.toHexString()));
    }

    @Test
    @DisplayName("TM-04.3-03 GitBaseService 对接 LocalGitRepoFixture 克隆、新建/追踪远端分支、提交与推送")
    void shouldCloneBranchCommitPushAndTrackExistingRemoteBranch() throws Exception {
        try (LocalGitRepoFixture repo = LocalGitRepoFixture.createWithInitialCommit("main")) {
            Path localClone = tempDir.resolve("clone-1");
            GroupGitInfoDto info = gitInfo(repo.remoteUrl(), "main", null);
            gitHubService.cloneRepo(info, localClone.toString());
            gitHubService.createBranch(localClone.toString(), "export-v1");
            Files.writeString(localClone.resolve("payload.txt"), "hello-gitops-1");
            gitHubService.commit(info, localClone.toString(), "export v1");
            gitHubService.push(info, localClone.toString(), "export-v1");

            assertTrue(repo.listBranches().contains("export-v1"));
            try (Git bare = Git.open(repo.bareRepoPath().toFile())) {
                var ref = bare.getRepository().findRef("refs/heads/export-v1");
                assertNotNull(ref);
                try (org.eclipse.jgit.revwalk.RevWalk rw = new org.eclipse.jgit.revwalk.RevWalk(bare.getRepository())) {
                    var rev = rw.parseCommit(ref.getObjectId());
                    assertEquals("Tapdata Manager", rev.getAuthorIdent().getName());
                    assertEquals("Tapdata Manager", rev.getCommitterIdent().getName());
                }
            }

            // 二次克隆并对远端已存在同名分支按 TRACK 检出并追加推送
            Path localClone2 = tempDir.resolve("clone-2");
            gitHubService.cloneRepo(info, localClone2.toString());
            gitHubService.createBranch(localClone2.toString(), "export-v1");
            Files.writeString(localClone2.resolve("payload.txt"), "hello-gitops-2");
            gitHubService.commit(info, localClone2.toString(), "export v2");
            gitHubService.push(info, localClone2.toString(), "export-v1");
            assertEquals("export v2", repo.latestCommitMessage("export-v1").trim());
        }
    }

    @Test
    @DisplayName("TM-04.3-04 GitBaseService 打 Tag 推送与分支分叉 non-fast-forward 冲突拦截")
    void shouldPushTagRejectDivergedPushAndValidateLocalPath() throws Exception {
        try (LocalGitRepoFixture repo = LocalGitRepoFixture.createWithInitialCommit("main")) {
            Path cloneA = tempDir.resolve("clone-a");
            Path cloneB = tempDir.resolve("clone-b");
            GroupGitInfoDto info = gitInfo(repo.remoteUrl(), "main", null);

            gitHubService.cloneRepo(info, cloneA.toString());
            gitHubService.cloneRepo(info, cloneB.toString());

            Files.writeString(cloneA.resolve("a.txt"), "from-a");
            gitHubService.commit(info, cloneA.toString(), "commit-a");
            gitHubService.push(info, cloneA.toString(), "main");
            gitHubService.createTag(info, "v1.0.0", cloneA.toString());
            assertTrue(repo.listTags().contains("v1.0.0"));

            // cloneB 基于旧 commit 分叉推送应被 non-fast-forward 拦截
            Files.writeString(cloneB.resolve("b.txt"), "from-b");
            gitHubService.commit(info, cloneB.toString(), "commit-b");
            BizException pushEx = assertThrows(BizException.class, () -> gitHubService.push(info, cloneB.toString(), "main"));
            assertEquals("Git.Push.Failed", pushEx.getErrorCode());

            BizException existsEx = assertThrows(BizException.class, () -> gitHubService.cloneRepo(info, cloneA.toString()));
            assertEquals("Git.LocalPath.AlreadyExists", existsEx.getErrorCode());

            Path missing = tempDir.resolve("does-not-exist");
            assertEquals("Git.LocalPath.NotExists", assertThrows(BizException.class, () -> gitHubService.push(info, missing.toString(), "main")).getErrorCode());
            assertEquals("Git.LocalPath.NotExists", assertThrows(BizException.class, () -> gitHubService.createTag(info, "v2", missing.toString())).getErrorCode());
        }
    }

    @Test
    @DisplayName("TM-04.3-05 GitHubService#createPullRequest 对接 InProcessHttpMockServer 创 PR 与幂等复用")
    void shouldCreatePullRequestAndReuseExistingOpenPr() {
        try (InProcessHttpMockServer mock = InProcessHttpMockServer.startHttp()) {
            AtomicReference<String> capturedEndpoint = new AtomicReference<>();
            AtomicReference<String> capturedToken = new AtomicReference<>();
            AtomicInteger postCount = new AtomicInteger();

            mock.handle("GET", "/api/v3/repos/acme/demo", r -> jsonResponse(200,
                    "{\"id\":1,\"name\":\"demo\",\"full_name\":\"acme/demo\",\"default_branch\":\"main\"}"));
            mock.handle("GET", "/api/v3/repos/acme/demo/pulls", r -> jsonResponse(200, "[]"));
            AtomicReference<String> capturedPrBody = new AtomicReference<>();
            mock.handle("POST", "/api/v3/repos/acme/demo/pulls", r -> {
                postCount.incrementAndGet();
                capturedPrBody.set(r.body());
                return jsonResponse(201, "{\"number\":10,\"html_url\":\"https://ghes.example/acme/demo/pull/10\",\"state\":\"open\"}");
            });

            try (MockedConstruction<ImpatientHttpConnector> ignored = redirectGitHubToMock(mock, capturedEndpoint, capturedToken)) {
                GroupGitInfoDto info = gitInfo("https://ghes.example/acme/demo.git", null, "tok-pr-1");
                String createdUrl = gitHubService.createPullRequest(info, "export-branch", null, "body");
                assertEquals("https://ghes.example/acme/demo/pull/10", createdUrl);
                assertEquals("https://ghes.example/api/v3", capturedEndpoint.get());
                assertEquals("tok-pr-1", capturedToken.get());
                assertEquals(1, postCount.get());
                var prJson = Stage9ATm04Support.parseJson(capturedPrBody.get());
                assertEquals("Export: export-branch", prJson.path("title").asText());
                assertEquals("main", prJson.path("base").asText());

                // 再次调用 Mock 返回既有 OPEN PR -> 幂等复用，不重复 POST
                mock.handle("GET", "/api/v3/repos/acme/demo/pulls", r -> jsonResponse(200,
                        "[{\"number\":10,\"html_url\":\"https://ghes.example/acme/demo/pull/10\",\"state\":\"open\"}]"));
                String reusedUrl = gitHubService.createPullRequest(info, "export-branch", "ignored", "ignored");
                assertEquals("https://ghes.example/acme/demo/pull/10", reusedUrl);
                assertEquals(1, postCount.get());
            }
        }
    }

    @Test
    @DisplayName("TM-04.3-06 GitHubService#listTags 按时间戳取最新 Tag、日期降级与非法 repoUrl 拦截")
    void shouldSelectLatestTagHandleMissingDateAndRejectInvalidRepoUrl() throws Exception {
        try (InProcessHttpMockServer mock = InProcessHttpMockServer.startHttp()) {
            AtomicReference<String> endpoint = new AtomicReference<>();
            AtomicReference<String> token = new AtomicReference<>();
            mock.handle("GET", "/api/v3/repos/acme/demo", r -> jsonResponse(200,
                    "{\"id\":1,\"name\":\"demo\",\"full_name\":\"acme/demo\",\"default_branch\":\"main\"}"));
            mock.handle("GET", "/api/v3/repos/acme/demo/tags", r -> jsonResponse(200,
                    "[{\"name\":\"v1.0\",\"commit\":{\"sha\":\"aaa\"}},"
                            + "{\"name\":\"v2.0\",\"commit\":{\"sha\":\"bbb\"}},"
                            + "{\"name\":\"v1.5\",\"commit\":{\"sha\":\"ccc\"}}]"));
            mock.handle("GET", "/api/v3/repos/acme/demo/commits/aaa", r -> jsonResponse(200,
                    "{\"sha\":\"aaa\",\"commit\":{\"committer\":{\"date\":\"2026-01-01T00:00:00Z\"}}}"));
            mock.handle("GET", "/api/v3/repos/acme/demo/commits/bbb", r -> jsonResponse(200,
                    "{\"sha\":\"bbb\",\"commit\":{\"committer\":{\"date\":\"2026-06-01T00:00:00Z\"}}}"));
            mock.handle("GET", "/api/v3/repos/acme/demo/commits/ccc", r -> jsonResponse(500, "{\"message\":\"boom\"}"));

            try (MockedConstruction<ImpatientHttpConnector> ignored = redirectGitHubToMock(mock, endpoint, token)) {
                GroupGitInfoDto info = gitInfo("https://ghes.example/acme/demo.git", "main", "tok-tag");
                assertEquals("v2.0", gitHubService.lastestTagName(info));

                UserDetail admin = newAdmin("04306");
                ObjectId grpId = Stage9ATm04Support.seedGroupDoc(seed, seed.uniqueName("tag-grp"), List.of(),
                        new Document("repoUrl", "https://ghes.example/acme/demo.git").append("branch", "main").append("token", "tok-tag"),
                        admin);
                String mockMvcBody = mockMvc.perform(asUser(
                                org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get("/api/groupInfo/lastestGitTag/" + grpId.toHexString()),
                                admin))
                        .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.status().isOk())
                        .andReturn().getResponse().getContentAsString();
                assertEquals("ok", Stage9ATm04Support.parseJson(mockMvcBody).path("code").asText());
                assertEquals("v2.0", Stage9ATm04Support.parseJson(mockMvcBody).path("data").asText());

                // 空 Tag 列表返回空串 ""
                mock.handle("GET", "/api/v3/repos/acme/demo/tags", r -> jsonResponse(200, "[]"));
                assertEquals("", gitHubService.lastestTagName(info));
            }
        }

        BizException badUrlEx = assertThrows(BizException.class,
                () -> gitHubService.listTags(gitInfo("not-a-valid-url", "main", "tok")));
        assertEquals("Git.RepoUrl.InvalidFormat", badUrlEx.getErrorCode());
    }

    @Test
    @DisplayName("TM-04.3-07 GitGroupTransferStrategy 全链路编排、旧过期文件清理、步骤审计与临时目录回收")
    void shouldExportToGitCleanStaleFilesRecordStepsAndCleanupTempDir() throws Exception {
        try (LocalGitRepoFixture repo = LocalGitRepoFixture.createWithInitialCommit("main")) {
            Path seedWorktree = repo.cloneIntoTempWorktree("main");
            Path staleFile = seedWorktree.resolve("demo_tapdata_export/Connection/stale.json");
            Files.createDirectories(staleFile.getParent());
            Files.writeString(staleFile, "{}");
            LocalGitRepoFixture.runGit(seedWorktree, "add", ".");
            LocalGitRepoFixture.runGit(seedWorktree, "commit", "-m", "add stale file");
            LocalGitRepoFixture.runGit(seedWorktree, "push", "origin", "main");

            GitService spyGit = unwrappedSpyGitService();
            doReturn(List.of()).when(spyGit).listTags(any());
            doReturn("https://ghes.example/acme/demo/pull/42").when(spyGit).createPullRequest(any(), anyString(), any(), any());
            GitGroupTransferStrategy strategy = new GitGroupTransferStrategy(new GitServiceRouter(List.of(spyGit)));

            GroupInfoDto group = new GroupInfoDto();
            group.setName("demo");
            group.setGitInfo(gitInfo(repo.remoteUrl(), "main", "tok-no-leak"));
            GroupInfoRecordDto rec = new GroupInfoRecordDto();
            Map<String, byte[]> contents = new LinkedHashMap<>();
            contents.put("GroupInfo.json", Stage9ATm04Support.utf8("[]"));
            contents.put("Connection/fresh.json", Stage9ATm04Support.utf8("{\"fresh\":true}"));

            strategy.exportGroups(new GroupExportRequest(null, contents, "demo", group, "v3.0.0", "release-3", "PR Title", "PR Desc", rec));

            assertTrue(repo.listBranches().contains("release-3"));
            assertTrue(repo.listTags().contains("v3.0.0"));
            Path verifyClone = tempDir.resolve("verify-release-3");
            try (Git ignoredGit = Git.cloneRepository()
                    .setURI(repo.remoteUrl())
                    .setBranch("release-3")
                    .setDirectory(verifyClone.toFile())
                    .call()) {
                assertTrue(Files.exists(verifyClone.resolve("demo_tapdata_export/Connection/fresh.json")));
                assertFalse(Files.exists(verifyClone.resolve("demo_tapdata_export/Connection/stale.json")), "过期子目录文件应被清除");
            }
            assertTrue(rec.getGitOperationSteps().stream().allMatch(s -> s.getStatus() == GitOperationStep.StepStatus.SUCCESS));
            assertTrue(rec.getGitOperationSteps().stream().anyMatch(s -> "Create Pull Request".equals(s.getStepName())));
            String tempDirMsg = rec.getGitOperationSteps().stream()
                    .filter(s -> "Create Local Temp Directory".equals(s.getStepName()))
                    .map(GitOperationStep::getMessage).findFirst().orElseThrow();
            String clonedTempPath = tempDirMsg.substring(tempDirMsg.indexOf("Created directory: ") + "Created directory: ".length()).trim();
            assertFalse(Files.exists(Path.of(clonedTempPath)), "finally 应彻底删除临时克隆目录: " + clonedTempPath);
        }
    }

    @Test
    @DisplayName("TM-04.3-08 GitGroupTransferStrategy 重复 Tag 前置阻断与无变更工作区短路跳过")
    void shouldBlockDuplicateTagBeforeCloneAndSkipCleanWorktree() throws Exception {
        try (LocalGitRepoFixture repo = LocalGitRepoFixture.createWithInitialCommit("main")) {
            GitTag existingTag = new GitTag();
            existingTag.setTag("v9.9.9");
            GitService dupTagService = unwrappedSpyGitService();
            doReturn(List.of(existingTag)).when(dupTagService).listTags(any());
            GitGroupTransferStrategy dupStrategy = new GitGroupTransferStrategy(new GitServiceRouter(List.of(dupTagService)));

            GroupInfoDto group = new GroupInfoDto();
            group.setName("demo");
            group.setGitInfo(gitInfo(repo.remoteUrl(), "main", "tok"));
            BizException dupEx = assertThrows(BizException.class, () -> dupStrategy.exportGroups(
                    new GroupExportRequest(null, Map.of("GroupInfo.json", Stage9ATm04Support.utf8("[]")),
                            "demo", group, "v9.9.9", "br-dup", "t", "d", new GroupInfoRecordDto())));
            assertEquals("Git.Tag.AlreadyExists", dupEx.getErrorCode());
            verify(dupTagService, never()).cloneRepo(any(), anyString());

            // 预置相同文件 -> working tree clean -> 短路跳过 Commit/Push/PR/Tag
            Path seedWorktree = repo.cloneIntoTempWorktree("main");
            Path sameFile = seedWorktree.resolve("demo_tapdata_export/GroupInfo.json");
            Files.createDirectories(sameFile.getParent());
            Files.writeString(sameFile, "[]");
            LocalGitRepoFixture.runGit(seedWorktree, "add", ".");
            LocalGitRepoFixture.runGit(seedWorktree, "commit", "-m", "seed same");
            LocalGitRepoFixture.runGit(seedWorktree, "push", "origin", "main");

            GitService cleanService = unwrappedSpyGitService();
            doReturn(List.of()).when(cleanService).listTags(any());
            GitGroupTransferStrategy cleanStrategy = new GitGroupTransferStrategy(new GitServiceRouter(List.of(cleanService)));
            GroupInfoRecordDto rec = new GroupInfoRecordDto();
            cleanStrategy.exportGroups(new GroupExportRequest(null, Map.of("GroupInfo.json", Stage9ATm04Support.utf8("[]")),
                    "demo", group, "v1.0.1", "br-clean", "t", "d", rec));
            assertTrue(rec.getGitOperationSteps().stream().anyMatch(s -> "Skip Commit/Push/PR".equals(s.getStepName())));
            verify(cleanService, never()).commit(any(), anyString(), anyString());
            verify(cleanService, never()).push(any(), anyString(), anyString());
            verify(cleanService, never()).createPullRequest(any(), anyString(), any(), any());
            verify(cleanService, never()).createTag(any(), anyString(), anyString());
        }
    }

    @Test
    @DisplayName("TM-04.3-09 Git 鉴权失败（401/403）、读超时与异步失败落库且全链路绝不泄露明文 Token")
    void shouldFailCleanlyOnAuthErrorWithoutLeakingToken() throws Exception {
        String secretToken = "ghp_NeverLeakThisToken123456";
        try (InProcessHttpMockServer mock = InProcessHttpMockServer.startHttp()) {
            AtomicReference<String> endpoint = new AtomicReference<>();
            AtomicReference<String> token = new AtomicReference<>();
            for (int status : List.of(401, 403)) {
                mock.handle("GET", "/api/v3/repos/acme/demo", r -> jsonResponse(status, "{\"message\":\"Denied\"}"));
                try (MockedConstruction<ImpatientHttpConnector> ignored = redirectGitHubToMock(mock, endpoint, token)) {
                    BizException listEx = assertThrows(BizException.class,
                            () -> gitHubService.listTags(gitInfo("https://ghes.example/acme/demo.git", "main", secretToken)));
                    assertEquals("Git.ListTags.Failed", listEx.getErrorCode());
                    ItAssertions.assertNoSecretLeaked(String.valueOf(listEx.getMessage()), secretToken);

                    BizException prEx = assertThrows(BizException.class,
                            () -> gitHubService.createPullRequest(gitInfo("https://ghes.example/acme/demo.git", "main", secretToken), "b", "t", "d"));
                    assertEquals("Git.PullRequest.Failed", prEx.getErrorCode());
                    ItAssertions.assertNoSecretLeaked(String.valueOf(prEx.getMessage()), secretToken);
                }
            }

            // 模拟读超时（直接对 MockServer 返回 SocketTimeoutException）
            try (MockedConstruction<ImpatientHttpConnector> ignored = mockConstruction(ImpatientHttpConnector.class,
                    (connector, ctx) -> when(connector.connect(any(java.net.URL.class)))
                            .thenThrow(new java.net.SocketTimeoutException("Read timed out")))) {
                BizException timeoutEx = assertThrows(BizException.class,
                        () -> gitHubService.listTags(gitInfo("https://ghes.example/acme/demo.git", "main", secretToken)));
                assertEquals("Git.ListTags.Failed", timeoutEx.getErrorCode());
                ItAssertions.assertNoSecretLeaked(String.valueOf(timeoutEx.getMessage()), secretToken);
            }
        }

        GroupGitInfoDto badRepo = gitInfo("file:///nonexistent/repo-" + Stage9ATm04Support.shortTag() + ".git", "main", secretToken);
        BizException cloneEx = assertThrows(BizException.class,
                () -> gitHubService.cloneRepo(badRepo, tempDir.resolve("bad-clone").toString()));
        assertEquals("Git.Clone.Failed", cloneEx.getErrorCode());
        ItAssertions.assertNoSecretLeaked(String.valueOf(cloneEx.getMessage()), secretToken);

        // 经 /api/groupInfo/batch/load/git 触发一次失败导出，验证落库 failed 状态、失败步骤与不泄露 token
        UserDetail admin = newAdmin("04309");
        String httpToken = seed.seedAccessToken(admin);
        ObjectId grpId = Stage9ATm04Support.seedGroupDoc(seed, seed.uniqueName("git-fail-grp"), List.of(),
                new Document("repoUrl", "https://ghes.example/acme/demo.git").append("branch", "main").append("token", secretToken),
                admin);
        GitService failingGit = unwrappedSpyGitService();
        doThrow(new BizException("Git.ListTags.Failed", "401 Unauthorized")).when(failingGit).listTags(any());
        GitGroupTransferStrategy failingStrategy = new GitGroupTransferStrategy(new GitServiceRouter(List.of(failingGit)));
        var fakeRegistry = mock(com.tapdata.tm.group.service.transfer.GroupTransferStrategyRegistry.class);
        when(fakeRegistry.getStrategy(GroupTransferType.GIT)).thenReturn(failingStrategy);
        try (AutoCloseable ignored = Stage9ATm04Support.replaceField(groupInfoService, "transferStrategyRegistry", fakeRegistry)) {
            Stage9ATm04Support.assertHttpOk(
                    httpPostJson("/api/groupInfo/batch/load/git",
                            Stage9ATm04Support.toJson(Map.of(
                                    "groupIds", List.of(grpId.toHexString()),
                                    "groupTransferType", "GIT",
                                    "gitTag", "v-fail",
                                    "gitBranchName", "br-fail")),
                            bearerHeaders(httpToken)),
                    "触发失败 Git 导出");
            awaitUntil(Duration.ofSeconds(15), () -> {
                Document rec = mongoTemplate.getCollection(Stage9ATm04Support.COLL_GROUP_INFO_RECORD)
                        .find(new Document("groupTransferType", "GIT").append("user_id", admin.getUserId())).first();
                if (rec == null || !"failed".equals(rec.getString("status"))) {
                    return false;
                }
                List<Document> steps = rec.getList("gitOperationSteps", Document.class);
                return steps != null && !steps.isEmpty();
            }, "等待 Git 失败导出记录落库");
            Document failedRec = mongoTemplate.getCollection(Stage9ATm04Support.COLL_GROUP_INFO_RECORD)
                    .find(new Document("groupTransferType", "GIT").append("user_id", admin.getUserId())).first();
            assertNotNull(failedRec);
            assertEquals("failed", failedRec.getString("status"));
            assertTrue(failedRec.getList("gitOperationSteps", Document.class).stream()
                    .anyMatch(s -> "FAILED".equals(s.getString("status"))));
            ItAssertions.assertNoSecretLeaked(failedRec.toJson(), secretToken);
        }
    }

    @Test
    @DisplayName("TM-04.3-10 GitServiceRouter 路由保护、未实现平台异常与 /batch/load/git 异步终态推进")
    void shouldGuardRouterUnsupportedMethodsAndCompleteAsyncGitExport() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> gitServiceRouter.route(null));
        GitServiceRouter emptyRouter = new GitServiceRouter(List.of());
        assertThrows(IllegalArgumentException.class, () -> emptyRouter.route(gitInfo("https://unknown.example/a/b.git", "main", "t")));

        GitBaseService barePlatform = new GitBaseService() {
            @Override
            public boolean supports(GroupGitInfoDto gitInfoDto) {
                return true;
            }
        };
        BizException prUnsupported = assertThrows(BizException.class,
                () -> barePlatform.createPullRequest(gitInfo("https://x/y.git", "m", "t"), "b", "t", "d"));
        BizException listUnsupported = assertThrows(BizException.class,
                () -> barePlatform.listTags(gitInfo("https://x/y.git", "m", "t")));
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#22/TM-DEF-158",
                "messages*.properties 缺失 Git.PullRequest.NotSupported 与 Git.ListTags.NotSupported 词条，导致 BizException 单参构造器将 errorCode 降级为 SystemError",
                "but was: <SystemError>",
                () -> assertAll(
                        () -> assertEquals("Git.PullRequest.NotSupported", prUnsupported.getErrorCode()),
                        () -> assertEquals("Git.ListTags.NotSupported", listUnsupported.getErrorCode())));

        // /batch/load/git 异步终态推进至 completed 并落库 gitOperationSteps
        try (LocalGitRepoFixture repo = LocalGitRepoFixture.createWithInitialCommit("main")) {
            UserDetail admin = newAdmin("04310");
            String token = seed.seedAccessToken(admin);
            ObjectId grpId = Stage9ATm04Support.seedGroupDoc(seed, "async-git-grp", List.of(),
                    new Document("repoUrl", "https://ghes.example/acme/demo.git").append("branch", "main").append("token", "tok-async"),
                    admin);

            GitService mockService = unwrappedSpyGitService();
            doReturn(List.of()).when(mockService).listTags(any());
            doAnswer(inv -> {
                GroupGitInfoDto g = inv.getArgument(0);
                GroupGitInfoDto local = gitInfo(repo.remoteUrl(), g.getBranch(), null);
                gitHubService.cloneRepo(local, inv.getArgument(1));
                return null;
            }).when(mockService).cloneRepo(any(), anyString());
            doAnswer(inv -> {
                GroupGitInfoDto local = gitInfo(repo.remoteUrl(), "main", null);
                gitHubService.push(local, inv.getArgument(1), inv.getArgument(2));
                return null;
            }).when(mockService).push(any(), anyString(), anyString());
            doReturn("https://ghes.example/acme/demo/pull/99").when(mockService).createPullRequest(any(), anyString(), any(), any());

            GitGroupTransferStrategy stubStrategy = new GitGroupTransferStrategy(new GitServiceRouter(List.of(mockService)));
            var fakeRegistry = mock(com.tapdata.tm.group.service.transfer.GroupTransferStrategyRegistry.class);
            when(fakeRegistry.getStrategy(GroupTransferType.GIT)).thenReturn(stubStrategy);

            try (AutoCloseable ignored = Stage9ATm04Support.replaceField(groupInfoService, "transferStrategyRegistry", fakeRegistry)) {
                Stage9ATm04Support.assertHttpOk(
                        httpPostJson("/api/groupInfo/batch/load/git",
                                Stage9ATm04Support.toJson(Map.of(
                                        "groupIds", List.of(grpId.toHexString()),
                                        "groupTransferType", "GIT",
                                        "gitBranchName", "async-export-1")),
                                bearerHeaders(token)),
                        "触发 Git 异步导出");

                awaitUntil(Duration.ofSeconds(15), () -> {
                    Document rec = mongoTemplate.getCollection(Stage9ATm04Support.COLL_GROUP_INFO_RECORD)
                            .find(new Document("groupTransferType", "GIT").append("user_id", admin.getUserId())).first();
                    if (rec == null || !"completed".equals(rec.getString("status"))) {
                        return false;
                    }
                    List<Document> steps = rec.getList("gitOperationSteps", Document.class);
                    return steps != null && !steps.isEmpty();
                }, "等待 Git 异步导出推进为 completed 并落库 gitOperationSteps");

                Document rec = mongoTemplate.getCollection(Stage9ATm04Support.COLL_GROUP_INFO_RECORD)
                        .find(new Document("groupTransferType", "GIT").append("user_id", admin.getUserId())).first();
                assertNotNull(rec);
                List<Document> steps = rec.getList("gitOperationSteps", Document.class);
                assertNotNull(steps);
                assertFalse(steps.isEmpty(), "gitOperationSteps 应已落库");
                ItAssertions.assertNoSecretLeaked(rec.toJson(), "tok-async");
            }
        }
    }
}
