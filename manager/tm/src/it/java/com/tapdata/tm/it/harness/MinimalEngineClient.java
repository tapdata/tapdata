package com.tapdata.tm.it.harness;

import com.tapdata.tm.commons.websocket.v1.MessageInfoV1;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * 最小引擎 WebSocket 客户端（基于 JDK 17 内置 {@link WebSocket}，零新增第三方依赖）。
 *
 * <p>直连真实 TM 的 {@code /ws/agent} 端点，支持：
 * <ul>
 *   <li>灵活握手凭证（{@code user_id} / {@code Authorization: Bearer} / {@code access_token} / {@code Cookie} / {@code Origin}）；</li>
 *   <li>{@code MessageInfoV1} 双向 RPC 调用与回包（{@link #callV1} / {@link #sendV1Return}）；</li>
 *   <li>心跳（{@code WEBSOCKET_HEALTH}/{@code TASK_PING}/{@code WORKER_PING}）与自动应答器（模拟 {@code testConnection}/{@code renew} 回执）；</li>
 *   <li>主动断连模拟引擎失联。</li>
 * </ul>
 */
public final class MinimalEngineClient implements AutoCloseable {

    private record AutoResponder(Predicate<String> matcher, Function<String, String> replyBuilder) {
    }

    private final WebSocket webSocket;
    private final BlockingQueue<String> inbox = new LinkedBlockingQueue<>();
    private final List<String> allMessages = new CopyOnWriteArrayList<>();
    private final List<String> autoReplies = new CopyOnWriteArrayList<>();
    private final List<AutoResponder> responders = new CopyOnWriteArrayList<>();
    private final CompletableFuture<String> closedFuture = new CompletableFuture<>();
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private MinimalEngineClient(WebSocket webSocket) {
        this.webSocket = webSocket;
    }

    /**
     * 以指定 {@code agentId} 与本地已播种的 {@code externalUserId} 连接真实 TM {@code /ws/agent}。
     */
    public static MinimalEngineClient connect(int port, String agentId, String externalUserId) {
        return connect(ConnectOptions.forAgent(port, agentId).header("user_id", externalUserId));
    }

    /**
     * 使用自定义头与查询参数连接真实 TM {@code /ws/agent}（支持 5 级凭证、Origin、URL Token 校验）。
     */
    public static MinimalEngineClient connect(ConnectOptions options) {
        URI uri = options.buildUri();
        Listener listener = new Listener();
        HttpClient client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .build();
        WebSocket.Builder wsBuilder = client.newWebSocketBuilder()
                .connectTimeout(Duration.ofSeconds(10));
        options.headers.forEach(wsBuilder::header);

        WebSocket ws = wsBuilder.buildAsync(uri, listener).join();
        MinimalEngineClient engineClient = new MinimalEngineClient(ws);
        listener.bind(engineClient.inbox, engineClient.allMessages, engineClient.responders, engineClient);
        return engineClient;
    }

    public boolean isClosed() {
        return closed.get();
    }

    /** 阻塞等待服务端断开或底层连接报错关闭，用于在活体强杀/断网测试中真实断言连接断开。 */
    public String awaitClosed(Duration timeout) {
        try {
            return closedFuture.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            throw new AssertionError("在 " + timeout.toSeconds() + "s 内未检测到 WebSocket 连接断开", e);
        }
    }

    void markClosed(String reason) {
        closed.set(true);
        closedFuture.complete(reason == null ? "closed" : reason);
    }

    public void sendText(String payload) {
        webSocket.sendText(payload, true).join();
    }

    /**
     * 发起 {@link MessageInfoV1} RPC 请求（{@code v1:<reqId>:<beanName>/<methodName>:<jsonBody>}）
     * 并等待服务端返回 {@code v1:<reqId>:return:<bodyJson>}。
     */
    public MessageInfoV1 callV1(String beanName, String methodName, String jsonBody, Duration timeout) {
        String reqId = UUID.randomUUID().toString().replace("-", "");
        String payload = MessageInfoV1.VERSION + MessageInfoV1.DELIMITER
                + reqId + MessageInfoV1.DELIMITER
                + beanName + "/" + methodName + MessageInfoV1.DELIMITER
                + (jsonBody == null ? "{}" : jsonBody);
        sendText(payload);
        String prefix = MessageInfoV1.VERSION + MessageInfoV1.DELIMITER
                + reqId + MessageInfoV1.DELIMITER
                + MessageInfoV1.RETURN_TYPE + MessageInfoV1.DELIMITER;
        String raw = awaitMessage(msg -> msg.startsWith(prefix), timeout);
        return MessageInfoV1.parse(raw);
    }

    /** 回复 TM 发来的 {@link MessageInfoV1} RPC 请求。 */
    public void sendV1Return(String reqId, String resultWrapJson) {
        String payload = MessageInfoV1.VERSION + MessageInfoV1.DELIMITER
                + reqId + MessageInfoV1.DELIMITER
                + MessageInfoV1.RETURN_TYPE + MessageInfoV1.DELIMITER
                + resultWrapJson;
        sendText(payload);
    }

    /** 注册自动应答器（收到匹配消息时自动回调生成回复并经 WS 发回 TM）。 */
    public MinimalEngineClient registerAutoResponder(Predicate<String> matcher, Function<String, String> replyBuilder) {
        responders.add(new AutoResponder(matcher, replyBuilder));
        return this;
    }

    /**
     * 协议预设 1：自动响应 TM 下发的 {@code testConnection} 指令，回推标准 {@code testConnectionResult} 报文。
     */
    public MinimalEngineClient stubTestConnection(boolean ok, String errorMessage) {
        return registerAutoResponder(
                msg -> msg.contains("\"testConnection\"") && !msg.contains("testConnectionResult"),
                raw -> buildTestConnectionReply(raw, ok, errorMessage)
        );
    }

    /**
     * 协议预设 2：自动响应 TM 下发的 {@code loadSchema} / {@code discoverSchema} 指令。
     */
    public MinimalEngineClient stubDiscoverSchema(List<String> tableNames) {
        List<String> safeTables = tableNames == null ? List.of() : List.copyOf(tableNames);
        return registerAutoResponder(
                msg -> msg.contains("\"loadSchema\"") || msg.contains("\"discoverSchema\""),
                raw -> buildDiscoverSchemaReply(raw, safeTables)
        );
    }

    /**
     * 协议预设 3：自动响应 TM 下发的任务重置（{@code reset} / {@code resetTask}）指令。
     */
    public MinimalEngineClient stubTaskReset(boolean succeed, String message) {
        return registerAutoResponder(
                msg -> msg.contains("\"resetTask\"") || msg.contains("\"reset\""),
                raw -> buildTaskResetReply(raw, succeed, message)
        );
    }

    static String buildTestConnectionReply(String rawRequest, boolean ok, String errorMessage) {
        String id = extractJsonString(rawRequest, "id");
        String status = ok ? "ready" : "invalid";
        String detail = ok
                ? "{\"stage_code\":\"CONNECTION_TEST\",\"status\":\"passed\"}"
                : "{\"stage_code\":\"CONNECTION_TEST\",\"status\":\"failed\",\"fail_message\":"
                        + quoteJson(errorMessage != null ? errorMessage : "it-connection-failed") + "}";
        return "{\"type\":\"testConnectionResult\",\"status\":\"SUCCESS\",\"result\":{"
                + "\"id\":" + quoteJson(id != null ? id : "") + ","
                + "\"status\":" + quoteJson(status) + ","
                + "\"response_body\":{\"validate_details\":[" + detail + "]}}}";
    }

    static String buildDiscoverSchemaReply(String rawRequest, List<String> tableNames) {
        String id = extractJsonString(rawRequest, "id");
        StringBuilder tablesJson = new StringBuilder("[");
        for (int i = 0; i < tableNames.size(); i++) {
            if (i > 0) {
                tablesJson.append(',');
            }
            tablesJson.append(quoteJson(tableNames.get(i)));
        }
        tablesJson.append(']');
        return "{\"type\":\"discoverSchemaResult\",\"status\":\"SUCCESS\",\"result\":{"
                + "\"id\":" + quoteJson(id != null ? id : "") + ","
                + "\"tables\":" + tablesJson + "}}";
    }

    static String buildTaskResetReply(String rawRequest, boolean succeed, String message) {
        String taskId = extractJsonString(rawRequest, "taskId");
        if (taskId == null) {
            taskId = extractJsonString(rawRequest, "id");
        }
        return "{\"type\":\"taskResetResult\",\"taskId\":" + quoteJson(taskId != null ? taskId : "")
                + ",\"status\":" + quoteJson(succeed ? "TASK_SUCCEED" : "TASK_FAILED")
                + ",\"message\":" + quoteJson(message != null ? message : (succeed ? "ok" : "reset-failed")) + "}";
    }

    private static String extractJsonString(String json, String field) {
        if (json == null || field == null) {
            return null;
        }
        String key = "\"" + field + "\"";
        int idx = json.indexOf(key);
        if (idx < 0) {
            return null;
        }
        int colon = json.indexOf(':', idx + key.length());
        if (colon < 0) {
            return null;
        }
        int firstQuote = json.indexOf('"', colon + 1);
        if (firstQuote < 0) {
            return null;
        }
        int endQuote = json.indexOf('"', firstQuote + 1);
        return endQuote > firstQuote ? json.substring(firstQuote + 1, endQuote) : null;
    }

    private static String quoteJson(String raw) {
        if (raw == null) {
            return "\"\"";
        }
        return "\"" + raw.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }

    public List<String> receivedMessages() {
        return List.copyOf(allMessages);
    }

    /** 返回自动应答器已生成并回推的报文快照（供断言预设确实被触发）。 */
    public List<String> autoReplies() {
        return List.copyOf(autoReplies);
    }

    /**
     * 等待并拉取一条满足条件的文本消息（先查已缓存的历史消息，再阻塞等待新消息）。
     */
    public String awaitMessage(Predicate<String> matcher, Duration timeout) {
        for (String existing : allMessages) {
            if (matcher.test(existing)) {
                return existing;
            }
        }
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            if (remainingMs <= 0) {
                break;
            }
            try {
                String msg = inbox.poll(Math.min(remainingMs, 200L), TimeUnit.MILLISECONDS);
                if (msg != null && matcher.test(msg)) {
                    return msg;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("等待 WS 消息被中断", e);
            }
        }
        throw new AssertionError("在 " + timeout.toSeconds() + "s 内未收到预期 WS 消息，实际已收到("
                + allMessages.size() + "): " + allMessages);
    }

    @Override
    public void close() {
        try {
            webSocket.sendClose(WebSocket.NORMAL_CLOSURE, "it-done")
                    .orTimeout(3, TimeUnit.SECONDS)
                    .join();
        } catch (Throwable ignored) {
            webSocket.abort();
        }
    }

    public static final class ConnectOptions {
        private final int port;
        private final Map<String, String> queryParams = new LinkedHashMap<>();
        private final Map<String, String> headers = new LinkedHashMap<>();

        private ConnectOptions(int port) {
            this.port = port;
        }

        public static ConnectOptions forAgent(int port, String agentId) {
            return new ConnectOptions(port)
                    .query("agentId", agentId)
                    .query("singletonTag", "it-" + agentId);
        }

        public ConnectOptions query(String key, String value) {
            if (value != null) {
                queryParams.put(key, value);
            }
            return this;
        }

        public ConnectOptions header(String key, String value) {
            if (value != null) {
                headers.put(key, value);
            }
            return this;
        }

        public ConnectOptions bearerToken(String token) {
            return header("Authorization", "Bearer " + token);
        }

        URI buildUri() {
            StringBuilder sb = new StringBuilder("ws://127.0.0.1:").append(port).append("/ws/agent");
            if (!queryParams.isEmpty()) {
                sb.append('?');
                boolean first = true;
                for (Map.Entry<String, String> entry : queryParams.entrySet()) {
                    if (!first) sb.append('&');
                    first = false;
                    sb.append(URLEncoder.encode(entry.getKey(), StandardCharsets.UTF_8))
                            .append('=')
                            .append(URLEncoder.encode(entry.getValue(), StandardCharsets.UTF_8));
                }
            }
            return URI.create(sb.toString());
        }
    }

    private static final class Listener implements WebSocket.Listener {
        private final StringBuilder buffer = new StringBuilder();
        private final BlockingQueue<String> earlyQueue = new LinkedBlockingQueue<>();
        private volatile BlockingQueue<String> inbox;
        private volatile List<String> allMessages;
        private volatile List<AutoResponder> responders;
        private volatile MinimalEngineClient owner;
        private volatile String earlyCloseReason;

        void bind(
                BlockingQueue<String> inbox,
                List<String> allMessages,
                List<AutoResponder> responders,
                MinimalEngineClient owner) {
            this.inbox = inbox;
            this.allMessages = allMessages;
            this.responders = responders;
            this.owner = owner;
            String msg;
            while ((msg = earlyQueue.poll()) != null) {
                dispatchIncoming(msg);
            }
            if (earlyCloseReason != null) {
                owner.markClosed(earlyCloseReason);
            }
        }

        @Override
        public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
            String desc = "close:" + statusCode + ":" + (reason == null ? "" : reason);
            if (owner != null) {
                owner.markClosed(desc);
            } else {
                earlyCloseReason = desc;
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void onError(WebSocket webSocket, Throwable error) {
            String desc = "error:" + (error == null ? "unknown" : error.getClass().getSimpleName() + ":" + error.getMessage());
            if (owner != null) {
                owner.markClosed(desc);
            } else {
                earlyCloseReason = desc;
            }
        }

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            buffer.append(data);
            if (last) {
                String complete = buffer.toString();
                buffer.setLength(0);
                if (inbox != null && allMessages != null) {
                    dispatchIncoming(complete);
                } else {
                    earlyQueue.offer(complete);
                }
            }
            webSocket.request(1);
            return CompletableFuture.completedFuture(null);
        }

        private void dispatchIncoming(String complete) {
            allMessages.add(complete);
            inbox.offer(complete);
            if (responders != null && owner != null) {
                for (AutoResponder r : responders) {
                    if (r.matcher().test(complete)) {
                        String reply = r.replyBuilder().apply(complete);
                        if (reply != null) {
                            owner.autoReplies.add(reply);
                            CompletableFuture.runAsync(() -> owner.sendText(reply));
                        }
                    }
                }
            }
        }
    }
}
