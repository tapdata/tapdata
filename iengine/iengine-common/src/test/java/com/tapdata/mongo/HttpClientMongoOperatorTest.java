package com.tapdata.mongo;

import com.tapdata.constant.ConfigurationCenter;
import com.tapdata.constant.ConnectorConstant;
import com.tapdata.entity.LoginResp;
import com.tapdata.entity.User;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Collections;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.*;

public class HttpClientMongoOperatorTest {
    @Nested
    class ValidateTokenTest{
        HttpClientMongoOperator httpClientMongoOperator;
        ConfigurationCenter configurationCenter;
        @BeforeEach
        void init(){
            httpClientMongoOperator = mock(HttpClientMongoOperator.class);
            configurationCenter = new ConfigurationCenter();
            ReflectionTestUtils.setField(httpClientMongoOperator, "configCenter", configurationCenter);
        }
        @DisplayName("test validateToken when ExpiredTimestamp less than refreshBufferTime")
        @Test
        void test1(){
            doCallRealMethod().when(httpClientMongoOperator).validateToken();
            long ttl = 300;
            LoginResp loginResp = new LoginResp();
            loginResp.setExpiredTimestamp(System.currentTimeMillis() + ttl * 1000);
            loginResp.setTtl(ttl);

            configurationCenter.putConfig(ConfigurationCenter.LOGIN_INFO,loginResp);
            httpClientMongoOperator.validateToken();
            verify(httpClientMongoOperator,times(0)).refreshToken();
        }

        @DisplayName("test validateToken when ExpiredTimestamp Greater than refreshBufferTime")
        @Test
        void test2(){
            doCallRealMethod().when(httpClientMongoOperator).validateToken();
            long ttl = 300;
            LoginResp loginResp = new LoginResp();
            loginResp.setTtl(ttl);
            loginResp.setExpiredTimestamp(0);
            configurationCenter.putConfig(ConfigurationCenter.LOGIN_INFO, loginResp);
            httpClientMongoOperator.validateToken();
            verify(httpClientMongoOperator,times(1)).refreshToken();
        }
        @DisplayName("test validateToken when login info is null")
        @Test
        void test3(){
            doCallRealMethod().when(httpClientMongoOperator).validateToken();
            httpClientMongoOperator.validateToken();
            verify(httpClientMongoOperator,times(1)).refreshToken();
        }
    }
    @Nested
    class UpdateByIdTest {
        HttpClientMongoOperator httpClientMongoOperator;
        ConfigurationCenter configurationCenter;
        CapturingRestTemplateOperator restTemplateOperator;

        @BeforeEach
        void init() {
            configurationCenter = new ConfigurationCenter();
            restTemplateOperator = new CapturingRestTemplateOperator();
            httpClientMongoOperator = new HttpClientMongoOperator(null, null, restTemplateOperator, configurationCenter);
            configurationCenter.putConfig(ConfigurationCenter.TOKEN, "token");
            LoginResp loginResp = new LoginResp();
            loginResp.setTtl(300L);
            loginResp.setExpiredTimestamp(System.currentTimeMillis() + 300000L);
            configurationCenter.putConfig(ConfigurationCenter.LOGIN_INFO, loginResp);
        }

        @Test
        void shouldAppendIdBeforeQueryParameters() {
            httpClientMongoOperator.updateById(new Update(), ConnectorConstant.TASK_COLLECTION + "/running?agentId=fe1&taskRecordId=record1", "task1", Object.class);

            assertEquals(ConnectorConstant.TASK_COLLECTION + "/running/task1?agentId=fe1&taskRecordId=record1", restTemplateOperator.resource);
        }

        class CapturingRestTemplateOperator extends RestTemplateOperator {
            String resource;

            CapturingRestTemplateOperator() {
                super(Collections.singletonList("http://localhost"), 0);
            }

            @Override
            public <T> T postOne(Object obj, String resource, Class<T> className) {
                this.resource = resource;
                return null;
            }
        }
    }

    @Nested
    class RefreshTokenClass{
        HttpClientMongoOperator httpClientMongoOperator;
        ConfigurationCenter configurationCenter;
        String accessCode = "accessCode";
        RestTemplateOperator restTemplateOperator;
        Logger logger;

        @BeforeEach
        void init() {
            httpClientMongoOperator = mock(HttpClientMongoOperator.class);
            restTemplateOperator = mock(RestTemplateOperator.class);
            logger = mock(Logger.class);
            configurationCenter = new ConfigurationCenter();
            ReflectionTestUtils.setField(httpClientMongoOperator, "configCenter", configurationCenter);
            configurationCenter.putConfig(ConfigurationCenter.ACCESS_CODE, accessCode);
            ReflectionTestUtils.setField(httpClientMongoOperator, "restTemplateOperator", restTemplateOperator);
            ReflectionTestUtils.setField(httpClientMongoOperator, "logger", logger);
        }

        @DisplayName("test refresh success")
        @Test
        void test1() {
            String token = "testAccessToken";
            LoginResp loginResp = new LoginResp();
            loginResp.setCreated("2024-10-17T08:00:00Z");
            loginResp.setTtl(2000L);
            loginResp.setId(token);
            loginResp.setUserId("testUserId");
            when(restTemplateOperator.postOne(anyMap(), anyString(), any())).thenReturn(loginResp);
            User user = new User();
            user.setId("userId");
            when(httpClientMongoOperator.findOne(any(Query.class), anyString(), any())).thenReturn(user);
            doCallRealMethod().when(httpClientMongoOperator).refreshToken();
            httpClientMongoOperator.refreshToken();
            assertEquals(token, configurationCenter.getConfig(ConfigurationCenter.TOKEN));
        }
        @DisplayName("test refresh token error")
        @Test
        void test2() {
            when(restTemplateOperator.postOne(anyMap(), anyString(), any())).thenThrow(new RuntimeException("can not get token"));
            User user = new User();
            user.setId("userId");
            when(httpClientMongoOperator.findOne(any(Query.class), anyString(), any())).thenReturn(user);
            doCallRealMethod().when(httpClientMongoOperator).refreshToken();
            httpClientMongoOperator.refreshToken();
            verify(logger,times(6)).error(anyString(),anyString(),any(Exception.class));
        }
    }

    @Nested
    class InsertListProgressTest {
        HttpClientMongoOperator httpClientMongoOperator;
        RestTemplateOperator restTemplateOperator;

        @BeforeEach
        void init() {
            ConfigurationCenter configurationCenter = new ConfigurationCenter();
            LoginResp loginResp = new LoginResp();
            loginResp.setId("token");
            loginResp.setTtl(300L);
            loginResp.setExpiredTimestamp(System.currentTimeMillis() + 300000L);
            configurationCenter.putConfig(ConfigurationCenter.LOGIN_INFO, loginResp);
            restTemplateOperator = mock(RestTemplateOperator.class);
            httpClientMongoOperator = new HttpClientMongoOperator(null, null, restTemplateOperator, configurationCenter);
        }

        @Test
        void shouldReportCommittedCountBeforePropagatingFailure() {
            AtomicInteger committed = new AtomicInteger();
            RuntimeException failure = new RuntimeException("post failed at 3rd");
            AtomicInteger calls = new AtomicInteger();
            doAnswer(inv -> {
                if (calls.incrementAndGet() == 3) {
                    throw failure;
                }
                return true;
            }).when(restTemplateOperator).post(any(), eq(ConnectorConstant.INSPECT_DETAILS_COLLECTION), anyMap());

            List<String> items = Arrays.asList("d1", "d2", "d3", "d4", "d5");
            RuntimeException thrown = assertThrows(RuntimeException.class,
                    () -> httpClientMongoOperator.insertList(items, ConnectorConstant.INSPECT_DETAILS_COLLECTION, committed::set));
            assertSame(failure, thrown);
            assertEquals(2, committed.get());
            verify(restTemplateOperator, times(3)).post(any(), eq(ConnectorConstant.INSPECT_DETAILS_COLLECTION), anyMap());
        }

        @Test
        void shouldReportFullSizeWhenAllItemsSucceed() {
            List<Integer> progress = new ArrayList<>();
            when(restTemplateOperator.post(any(), eq(ConnectorConstant.INSPECT_DETAILS_COLLECTION), anyMap())).thenReturn(true);

            httpClientMongoOperator.insertList(Arrays.asList("d1", "d2", "d3"),
                    ConnectorConstant.INSPECT_DETAILS_COLLECTION, progress::add);

            assertEquals(Arrays.asList(1, 2, 3), progress);
        }
    }
}
