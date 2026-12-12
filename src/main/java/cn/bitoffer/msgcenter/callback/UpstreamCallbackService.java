package cn.bitoffer.msgcenter.callback;

import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.msgpush.provider.SharedHttpClientHolder;
import cn.bitoffer.msgcenter.observability.TraceIdContext;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * 上游业务异步 Webhook 状态回调服务（带 HMAC-SHA256 防篡改签名 + 失败自动退避重试）
 */
@Service
@Slf4j
public class UpstreamCallbackService {

    public static final String HEADER_TIMESTAMP = "X-MsgCenter-Timestamp";
    public static final String HEADER_SIGNATURE = "X-MsgCenter-Signature";

    private static final ObjectMapper RAW_MAPPER = new ObjectMapper();

    private final ThreadPoolExecutor callbackPool = new ThreadPoolExecutor(
            4, 8, 60L, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(512),
            r -> {
                Thread t = new Thread(r, "upstream-callback-");
                t.setDaemon(true);
                return t;
            },
            new ThreadPoolExecutor.CallerRunsPolicy()
    );

    @Autowired
    private SendMsgConf sendMsgConf;

    @Autowired
    private SharedHttpClientHolder httpClientHolder;

    public void notifyAsync(String notifyUrl, String msgId, MsgStatus status,
                            int channel, String provider, String traceId,
                            String batchId, String receiptInfo) {
        if (StringUtils.isBlank(notifyUrl)) {
            return;
        }
        callbackPool.submit(() -> TraceIdContext.runWithTraceId(traceId, () ->
                sendWithRetry(notifyUrl, msgId, status, channel, provider, traceId, batchId, receiptInfo)));
    }

    private void sendWithRetry(String notifyUrl, String msgId, MsgStatus status,
                               int channel, String provider, String traceId,
                               String batchId, String receiptInfo) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("msgId", msgId);
        payload.put("status", status.getStatus());
        payload.put("statusDesc", status.getDesc());
        payload.put("channel", channel);
        payload.put("provider", StringUtils.defaultString(provider, ""));
        payload.put("traceId", StringUtils.defaultString(traceId, ""));
        payload.put("batchId", StringUtils.defaultString(batchId, ""));
        payload.put("receiptInfo", StringUtils.defaultString(receiptInfo, ""));
        payload.put("callbackTimestamp", System.currentTimeMillis());

        String body;
        try {
            body = RAW_MAPPER.writeValueAsString(payload);
        } catch (Exception e) {
            log.error("[UpstreamCallback] 回调体序列化失败 msgId={}", msgId, e);
            return;
        }

        for (int attempt = 1; attempt <= 3; attempt++) {
            try {
                String ts = String.valueOf(System.currentTimeMillis());
                String sign = computeHmacSign(sendMsgConf.getCallbackSignSecret(), ts, body);

                HttpRequest req = HttpRequest.newBuilder()
                        .uri(URI.create(notifyUrl))
                        .timeout(Duration.ofSeconds(3))
                        .header("Content-Type", "application/json; charset=UTF-8")
                        .header(HEADER_TIMESTAMP, ts)
                        .header(HEADER_SIGNATURE, sign)
                        .header(TraceIdContext.HEADER_TRACE_ID, StringUtils.defaultString(traceId, ""))
                        .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                        .build();

                HttpResponse<String> resp = httpClientHolder.getClient()
                        .send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
                    log.info("[UpstreamCallback] 异步回调成功: msgId={}, status={}, url={}", msgId, status.getDesc(), notifyUrl);
                    return;
                }
                log.warn("[UpstreamCallback] 第{}次回调返回非2xx: code={}, msgId={}, url={}",
                        attempt, resp.statusCode(), msgId, notifyUrl);
            } catch (Exception e) {
                log.warn("[UpstreamCallback] 第{}次回调异常: msgId={}, url={}, err={}",
                        attempt, msgId, notifyUrl, e.getMessage());
            }
            if (attempt < 3) {
                try {
                    Thread.sleep(attempt * 500L);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    public static String computeHmacSign(String secret, String timestamp, String body) throws Exception {
        String content = timestamp + "." + body;
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        return Base64.getEncoder().encodeToString(mac.doFinal(content.getBytes(StandardCharsets.UTF_8)));
    }
}
