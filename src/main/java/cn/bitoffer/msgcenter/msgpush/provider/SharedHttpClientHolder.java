package cn.bitoffer.msgcenter.msgpush.provider;

import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ProxySelector;
import java.net.SocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Executors;

/**
 * 全局共享连接池化 Java 11 HttpClient
 * 统一服务飞书开放平台、阿里云/腾讯云短信 HTTP API、实时告警以及上游 Webhook 异步回调，
 * 复用 HTTP/1.1 Keep-Alive 与 HTTP/2 TCP 连接池，杜绝高并发短连接端口耗尽（TIME_WAIT）。
 * 支持按目标域名智能路由外网出站代理（本地环回与容器内网强制直连 NO_PROXY）。
 */
@Component
@Slf4j
public class SharedHttpClientHolder {

    private final SendMsgConf sendMsgConf;
    private volatile HttpClient httpClient;

    public SharedHttpClientHolder(SendMsgConf sendMsgConf) {
        this.sendMsgConf = sendMsgConf;
    }

    @PostConstruct
    public void init() {
        int timeoutMs = Math.max(1000, sendMsgConf.getChannelTimeoutMs());
        HttpClient.Builder builder = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofMillis(timeoutMs))
                .executor(Executors.newFixedThreadPool(16, r -> {
                    Thread t = new Thread(r, "shared-http-client-");
                    t.setDaemon(true);
                    return t;
                }));

        String proxyHost = sendMsgConf.getOutboundHttpProxyHost();
        int proxyPort = sendMsgConf.getOutboundHttpProxyPort();
        if (StringUtils.isNotBlank(proxyHost) && proxyPort > 0) {
            final Proxy outboundProxy = new Proxy(Proxy.Type.HTTP, new InetSocketAddress(proxyHost.trim(), proxyPort));
            builder.proxy(new ProxySelector() {
                @Override
                public List<Proxy> select(URI uri) {
                    String host = uri == null ? null : uri.getHost();
                    if (isLocalOrInternalHost(host)) {
                        return Collections.singletonList(Proxy.NO_PROXY);
                    }
                    return Collections.singletonList(outboundProxy);
                }

                @Override
                public void connectFailed(URI uri, SocketAddress sa, IOException ioe) {
                    log.warn("[SharedHttpClient] 外网代理连接失败: uri={}, proxy={}, err={}", uri, sa, ioe.getMessage());
                }
            });
            log.info("[SharedHttpClient] 已启用外网智能代理: {}:{}（本地与容器内网自动直连）", proxyHost.trim(), proxyPort);
        }

        this.httpClient = builder.build();
    }

    private boolean isLocalOrInternalHost(String host) {
        if (StringUtils.isBlank(host)) {
            return true;
        }
        String h = host.toLowerCase();
        return "localhost".equals(h)
                || "127.0.0.1".equals(h)
                || "::1".equals(h)
                || "host.docker.internal".equals(h)
                || !h.contains(".")
                || h.startsWith("10.")
                || h.startsWith("172.")
                || h.startsWith("192.168.");
    }

    public HttpClient getClient() {
        if (httpClient == null) {
            init();
        }
        return httpClient;
    }
}
