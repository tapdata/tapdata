package com.tapdata.tm.it.harness;

import com.alibaba.fastjson.JSON;
import com.tapdata.tm.utils.MD5Util;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/**
 * 最小集群管理 WebSocket 客户端，直连真实 TM {@code /ws/cluster/} 端点。
 *
 * <p>签名算法严格对齐 {@code WebSocketClusterServer#checkSign}：
 * 保持字段插入顺序序列化为 JSON（不含 {@code sign}），计算
 * {@code MD5("tapdata" + orderedJsonWithoutSign + "20200202")} 并回写 {@code sign}。
 */
public final class MinimalClusterClient implements AutoCloseable {

    private final WebSocket webSocket;
    private final BlockingQueue<String> inbox = new LinkedBlockingQueue<>();
    private final List<String> allMessages = new CopyOnWriteArrayList<>();

    private MinimalClusterClient(WebSocket webSocket) {
        this.webSocket = webSocket;
    }

    public static MinimalClusterClient connect(int port) {
        return connect(port, null);
    }

    public static MinimalClusterClient connect(int port, String externalUserId) {
        URI uri = URI.create("ws://127.0.0.1:" + port + "/ws/cluster/");
        Listener listener = new Listener();
        HttpClient client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .build();
        WebSocket.Builder builder = client.newWebSocketBuilder()
                .connectTimeout(Duration.ofSeconds(10));
        if (externalUserId != null && !externalUserId.isBlank()) {
            builder.header("user_id", externalUserId);
        }
        WebSocket ws = builder.buildAsync(uri, listener).join();
        MinimalClusterClient clusterClient = new MinimalClusterClient(ws);
        listener.bind(clusterClient.inbox, clusterClient.allMessages);
        return clusterClient;
    }

    /** 按生产算法签名并发送 {@code /ws/cluster/} 消息。 */
    public void sendSigned(String type, long timestampMillis, Map<String, Object> extraFields) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("type", type);
        payload.put("timestamp", timestampMillis);
        if (extraFields != null) {
            payload.putAll(extraFields);
        }
        payload.remove("sign");
        String sign = signPayload(payload);
        payload.put("sign", sign);
        sendRaw(JSON.toJSONString(payload));
    }

    /** 计算与 {@code WebSocketClusterServer#checkSign} 完全一致的 MD5 签名。 */
    public static String signPayload(Map<String, Object> orderedFieldsWithoutSign) {
        String raw = JSON.toJSONString(orderedFieldsWithoutSign);
        return MD5Util.stringToMD5("tapdata" + raw + "20200202");
    }

    public void sendRaw(String jsonText) {
        webSocket.sendText(jsonText, true).join();
    }

    public List<String> receivedMessages() {
        return List.copyOf(allMessages);
    }

    public String awaitMessage(Predicate<String> matcher, Duration timeout) {
        return awaitMessageSince(0, matcher, timeout);
    }

    /** 仅等待索引 {@code >= fromIndex} 的新消息，避免误命中先前步骤的历史记录。 */
    public String awaitMessageSince(int fromIndex, Predicate<String> matcher, Duration timeout) {
        int cursor = Math.max(0, fromIndex);
        long deadline = System.nanoTime() + timeout.toNanos();
        while (true) {
            int size = allMessages.size();
            while (cursor < size) {
                String candidate = allMessages.get(cursor++);
                if (matcher.test(candidate)) {
                    return candidate;
                }
            }
            long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            if (remainingMs <= 0) {
                break;
            }
            try {
                inbox.poll(Math.min(remainingMs, 100L), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("等待 /ws/cluster/ 消息被中断", e);
            }
        }
        throw new AssertionError("在 " + timeout.toSeconds() + "s 内未收到索引 >= " + fromIndex
                + " 的预期 /ws/cluster/ 消息，已收到(" + allMessages.size() + "): " + allMessages);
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

    private static final class Listener implements WebSocket.Listener {
        private final StringBuilder buffer = new StringBuilder();
        private final BlockingQueue<String> earlyQueue = new LinkedBlockingQueue<>();
        private volatile BlockingQueue<String> inbox;
        private volatile List<String> allMessages;

        void bind(BlockingQueue<String> inbox, List<String> allMessages) {
            this.inbox = inbox;
            this.allMessages = allMessages;
            String msg;
            while ((msg = earlyQueue.poll()) != null) {
                allMessages.add(msg);
                inbox.offer(msg);
            }
        }

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            buffer.append(data);
            if (last) {
                String complete = buffer.toString();
                buffer.setLength(0);
                if (inbox != null && allMessages != null) {
                    allMessages.add(complete);
                    inbox.offer(complete);
                } else {
                    earlyQueue.offer(complete);
                }
            }
            webSocket.request(1);
            return CompletableFuture.completedFuture(null);
        }
    }
}
