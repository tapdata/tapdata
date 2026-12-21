package io.tapdata.engine.it;

import io.tapdata.testsupport.TcpResetProxy;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 可控断连网络链路积木（对标 tapstate {@code CuttableLink}），将 {@link TcpResetProxy} 与
 * {@link TaskFixture.ConnSpec} 绑定，2 行代码即可对源库或目标库注入真实 TCP 断连与恢复。
 *
 * <pre>{@code
 * try (CuttableLink link = CuttableLink.wrap(pair.sourceSpec())) {
 *     // 使用 link.proxiedSpec() 准备并启动任务
 *     link.cut();      // 立即断开现有连接并拒绝新建连接
 *     link.restore();  // 恢复转发
 * }
 * }</pre>
 */
public final class CuttableLink implements AutoCloseable {

    private final TcpResetProxy proxy;
    private final TaskFixture.ConnSpec originalSpec;
    private final TaskFixture.ConnSpec proxiedSpec;

    private CuttableLink(TcpResetProxy proxy, TaskFixture.ConnSpec originalSpec, TaskFixture.ConnSpec proxiedSpec) {
        this.proxy = proxy;
        this.originalSpec = originalSpec;
        this.proxiedSpec = proxiedSpec;
    }

    /**
     * 为 MySQL / PostgreSQL / MongoDB {@link TaskFixture.ConnSpec} 挂载进程内可控 TCP 代理。
     */
    public static CuttableLink wrap(TaskFixture.ConnSpec spec) {
        Map<String, Object> origCfg = spec.config != null ? new LinkedHashMap<>(spec.config) : new LinkedHashMap<>();
        String targetHost;
        int targetPort;

        if (origCfg.containsKey("host") && origCfg.containsKey("port")) {
            targetHost = String.valueOf(origCfg.get("host"));
            targetPort = ((Number) origCfg.get("port")).intValue();
        } else if (origCfg.containsKey("uri")) {
            HostPort hp = parseMongoHostPort(String.valueOf(origCfg.get("uri")));
            targetHost = hp.host();
            targetPort = hp.port();
        } else {
            throw new IllegalArgumentException("无法从 ConnSpec 提取 host/port 或 uri: " + origCfg.keySet());
        }

        TcpResetProxy proxy;
        try {
            proxy = TcpResetProxy.start(targetHost, targetPort);
        } catch (IOException e) {
            throw new UncheckedIOException("启动 CuttableLink TCP 代理失败: " + targetHost + ":" + targetPort, e);
        }
        Map<String, Object> proxiedCfg = new LinkedHashMap<>(origCfg);
        if (proxiedCfg.containsKey("host")) {
            proxiedCfg.put("host", "127.0.0.1");
            proxiedCfg.put("port", proxy.port());
        }
        if (proxiedCfg.containsKey("uri")) {
            String origUri = String.valueOf(proxiedCfg.get("uri"));
            proxiedCfg.put("uri", origUri.replace(targetHost + ":" + targetPort, "127.0.0.1:" + proxy.port()));
        }

        TaskFixture.ConnSpec proxied = new TaskFixture.ConnSpec()
                .id(spec.id)
                .name(spec.name)
                .connectionType(spec.connectionType)
                .databaseType(spec.databaseType)
                .pdkHash(spec.pdkHash)
                .pdkType(spec.pdkType)
                .config(proxiedCfg);
        return new CuttableLink(proxy, spec, proxied);
    }

    public TaskFixture.ConnSpec originalSpec() {
        return originalSpec;
    }

    public TaskFixture.ConnSpec proxiedSpec() {
        return proxiedSpec;
    }

    public int listenPort() {
        return proxy.port();
    }

    /** 切断链路：立即重置现有 TCP 连接并拒绝后续新建连接。 */
    public void cut() {
        proxy.disconnect();
    }

    /** 恢复链路：重新放行 TCP 连接与字节转发。 */
    public void restore() {
        proxy.reconnect();
    }

    public boolean isCut() {
        return !proxy.isConnected();
    }

    @Override
    public void close() {
        proxy.close();
    }

    private record HostPort(String host, int port) {
    }

    private static HostPort parseMongoHostPort(String uri) {
        String withoutScheme = uri.startsWith("mongodb://") ? uri.substring("mongodb://".length()) : uri;
        int at = withoutScheme.lastIndexOf('@');
        String hostPart = at >= 0 ? withoutScheme.substring(at + 1) : withoutScheme;
        int slash = hostPart.indexOf('/');
        if (slash >= 0) {
            hostPart = hostPart.substring(0, slash);
        }
        int comma = hostPart.indexOf(',');
        if (comma >= 0) {
            hostPart = hostPart.substring(0, comma);
        }
        int colon = hostPart.lastIndexOf(':');
        if (colon <= 0) {
            return new HostPort(hostPart, 27017);
        }
        return new HostPort(hostPart.substring(0, colon), Integer.parseInt(hostPart.substring(colon + 1)));
    }
}
