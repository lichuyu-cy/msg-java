package cn.bitoffer.msgcenter.msgpush.channel;

import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.constant.Constants;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.msgpush.MsgPushService;
import cn.bitoffer.msgcenter.msgpush.base.ChannelMsgBase;
import cn.bitoffer.msgcenter.msgpush.provider.ChannelFaultSimulator;
import cn.bitoffer.msgcenter.msgpush.provider.SharedHttpClientHolder;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 飞书开放平台自定义机器人 v2 推送实现（支持主备路由切换、官方 HMAC-SHA256 签名校验、共享 HTTP 连接池以及 mock 压测/回执演练模式）
 */
@Service
@Slf4j
public class LarkServiceImpl implements MsgPushService {

    public static final String PROVIDER_FEISHU_WEBHOOK = "FEISHU_BOT_WEBHOOK";
    public static final String PROVIDER_FEISHU_BACKUP = "FEISHU_BOT_BACKUP";

    private static final ObjectMapper RAW_MAPPER = new ObjectMapper();

    private final ScheduledExecutorService receiptSimulatorExecutor = Executors.newScheduledThreadPool(2, r -> {
        Thread t = new Thread(r, "lark-receipt-sim-");
        t.setDaemon(true);
        return t;
    });

    @Autowired
    private SendMsgConf sendMsgConf;

    @Autowired
    private SharedHttpClientHolder httpClientHolder;

    @Autowired
    private ChannelFaultSimulator faultSimulator;

    @Autowired(required = false)
    private StringRedisTemplate stringRedisTemplate;

    @Override
    public void pushMsg(ChannelMsgBase msgBase) {
        boolean mockMode = "mock".equalsIgnoreCase(sendMsgConf.getLarkProviderMode());
        if (mockMode) {
            sendViaMockProviders(msgBase);
            return;
        }
        sendViaRealProviders(msgBase);
    }

    private boolean isBackupPreferred() {
        if (stringRedisTemplate == null) {
            return false;
        }
        try {
            String preferred = stringRedisTemplate.opsForValue().get(Constants.REDIS_KEY_PREFERRED_ROUTE + "LARK");
            return "BACKUP".equalsIgnoreCase(preferred);
        } catch (Exception e) {
            log.warn("[LarkRoute] 读取飞书主备路由偏好失败，回退默认 PRIMARY: {}", e.getMessage());
            return false;
        }
    }

    private void sendViaMockProviders(ChannelMsgBase msgBase) {
        boolean backupFirst = isBackupPreferred();
        String firstProvider = backupFirst ? PROVIDER_FEISHU_BACKUP : PROVIDER_FEISHU_WEBHOOK;
        String fallbackProvider = backupFirst ? PROVIDER_FEISHU_WEBHOOK : PROVIDER_FEISHU_BACKUP;
        String usedProvider;
        try {
            faultSimulator.maybeInjectFault(firstProvider);
            usedProvider = firstProvider;
        } catch (RuntimeException primaryEx) {
            log.warn("[LarkFailover] 仿真飞书首选通道 {} 故障，自动切换容灾通道 {}: {}",
                    firstProvider, fallbackProvider, primaryEx.getMessage());
            faultSimulator.maybeInjectFault(fallbackProvider);
            usedProvider = fallbackProvider;
        }
        msgBase.setExecutedProvider(usedProvider);
        log.debug("[Lark:{}] 仿真飞书通道受理成功: to={}, msgId={}", usedProvider, msgBase.getTo(), msgBase.getMsgId());

        if (StringUtils.isNotBlank(msgBase.getNotifyURL()) && StringUtils.isNotBlank(msgBase.getMsgId())) {
            final String providerFinal = usedProvider;
            receiptSimulatorExecutor.schedule(() -> fireSimulatedReceipt(msgBase.getMsgId(), providerFinal),
                    500, TimeUnit.MILLISECONDS);
        }
    }

    private void fireSimulatedReceipt(String msgId, String provider) {
        try {
            ChannelFaultSimulator.FaultRule rule = faultSimulator.getRule(provider);
            if (rule != null && rule.isDropReceipt()) {
                log.warn("[LarkReceiptSim] 命中 dropReceipt 静默故障演练，丢弃飞书回执: msgId={}, provider={}", msgId, provider);
                return;
            }
            boolean forceUndelivered = rule != null && rule.isForceUndelivered();
            String url = StringUtils.removeEnd(sendMsgConf.getSelfBaseUrl(), "/") + "/msg/receipt/lark";
            Map<String, Object> receipt = new LinkedHashMap<>();
            receipt.put("msgId", msgId);
            receipt.put("delivered", !forceUndelivered);
            receipt.put("provider", provider);
            receipt.put("receiptCode", forceUndelivered ? "ERR_BOT_TOKEN_INVALID" : "DELIVRD");
            receipt.put("receiptMessage", forceUndelivered ? "飞书机器人凭证失效或群拦截" : ("Feishu delivery confirmed by " + provider));
            receipt.put("reportTimestamp", System.currentTimeMillis());

            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(url))
                    .timeout(Duration.ofSeconds(3))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(RAW_MAPPER.writeValueAsString(receipt), StandardCharsets.UTF_8))
                    .build();
            httpClientHolder.getClient().sendAsync(req, HttpResponse.BodyHandlers.discarding());
        } catch (Exception e) {
            log.warn("[LarkReceiptSim] 模拟飞书回执推送异常 msgId={}", msgId, e);
        }
    }

    private void sendViaRealProviders(ChannelMsgBase msgBase) {
        boolean backupFirst = isBackupPreferred();
        String primaryUrl = (msgBase.getTo() != null && msgBase.getTo().startsWith("https://"))
                ? msgBase.getTo() : sendMsgConf.getFeishuWebhookUrl();
        String primarySecret = sendMsgConf.getFeishuWebhookSecret();
        String backupUrl = StringUtils.defaultIfBlank(sendMsgConf.getFeishuBackupWebhookUrl(), primaryUrl);
        String backupSecret = StringUtils.defaultIfBlank(sendMsgConf.getFeishuBackupWebhookSecret(), primarySecret);

        String firstProvider = backupFirst ? PROVIDER_FEISHU_BACKUP : PROVIDER_FEISHU_WEBHOOK;
        String firstUrl = backupFirst ? backupUrl : primaryUrl;
        String firstSecret = backupFirst ? backupSecret : primarySecret;
        String secondProvider = backupFirst ? PROVIDER_FEISHU_WEBHOOK : PROVIDER_FEISHU_BACKUP;
        String secondUrl = backupFirst ? primaryUrl : backupUrl;
        String secondSecret = backupFirst ? primarySecret : backupSecret;

        String text = buildFormattedText(msgBase);
        try {
            faultSimulator.maybeInjectFault(firstProvider);
            if (StringUtils.isBlank(firstUrl)) {
                throw new BusinessException(ErrorCode.PUSH_MSG_ERROR, "未配置飞书 Webhook URL，请检查 .env 配置");
            }
            sendFeishuTextMessage(firstUrl, firstSecret, text);
            msgBase.setExecutedProvider(firstProvider);
            log.info("[LarkChannel] 飞书真实推送成功: provider={}, msgId={}, traceId={}",
                    firstProvider, msgBase.getMsgId(), msgBase.getTraceId());
        } catch (RuntimeException firstEx) {
            if (StringUtils.isNotBlank(secondUrl) && !secondProvider.equals(firstProvider)) {
                log.warn("[LarkFailover] 首选飞书通道 {} 异常，切换容灾通道 {}: {}",
                        firstProvider, secondProvider, firstEx.getMessage());
                faultSimulator.maybeInjectFault(secondProvider);
                sendFeishuTextMessage(secondUrl, secondSecret, text);
                msgBase.setExecutedProvider(secondProvider);
                return;
            }
            throw firstEx;
        }
    }

    /**
     * 通用飞书机器人发送方法（同时供飞书业务渠道与实时运维告警服务复用）
     */
    public void sendFeishuTextMessage(String webhookUrl, String secret, String text) {
        try {
            Map<String, Object> body = new LinkedHashMap<>();
            if (StringUtils.isNotBlank(secret)) {
                long timestampSec = System.currentTimeMillis() / 1000L;
                body.put("timestamp", String.valueOf(timestampSec));
                body.put("sign", computeFeishuSign(timestampSec, secret));
            }
            body.put("msg_type", "text");
            Map<String, String> content = new LinkedHashMap<>();
            content.put("text", text);
            body.put("content", content);

            String jsonBody = RAW_MAPPER.writeValueAsString(body);
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(webhookUrl))
                    .timeout(Duration.ofMillis(Math.max(1500, sendMsgConf.getChannelTimeoutMs())))
                    .header("Content-Type", "application/json; charset=UTF-8")
                    .POST(HttpRequest.BodyPublishers.ofString(jsonBody, StandardCharsets.UTF_8))
                    .build();

            HttpResponse<String> response = httpClientHolder.getClient()
                    .send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));

            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                throw new BusinessException(ErrorCode.PUSH_MSG_ERROR,
                        "飞书 Webhook HTTP 状态异常: " + response.statusCode() + " body=" + response.body());
            }

            JsonNode respJson = RAW_MAPPER.readTree(response.body());
            int code = respJson.has("code") ? respJson.get("code").asInt(-1)
                    : (respJson.has("StatusCode") ? respJson.get("StatusCode").asInt(-1) : 0);
            if (code != 0) {
                throw new BusinessException(ErrorCode.PUSH_MSG_ERROR,
                        "飞书网关返回业务错误: code=" + code + ", body=" + response.body());
            }
        } catch (BusinessException e) {
            throw e;
        } catch (Exception e) {
            throw new BusinessException(ErrorCode.PUSH_MSG_ERROR, "调用飞书开放平台异常: " + e.getMessage());
        }
    }

    /**
     * 发送飞书交互式卡片（支持告警诊断报告与带批准/拒绝回调按钮的 HITL 审批卡片；未配置 Webhook 时本地安全降级）
     */
    public Map<String, Object> sendFeishuInteractiveCard(String title, String level, String markdownBody,
                                                         String approveUrl, String rejectUrl) {
        String webhookUrl = sendMsgConf.getAlertFeishuWebhookUrl();
        String secret = sendMsgConf.getAlertFeishuWebhookSecret();
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("title", title);
        result.put("level", StringUtils.defaultIfBlank(level, "INFO"));
        result.put("approveUrl", approveUrl);
        result.put("rejectUrl", rejectUrl);

        if (StringUtils.isBlank(webhookUrl)) {
            log.info("[FeishuCard:LocalFallback] 未配置飞书 Webhook，本地记录卡片通知: level={}, title={}\n{}\napproveUrl={}\nrejectUrl={}",
                    level, title, markdownBody, approveUrl, rejectUrl);
            result.put("deliveredToFeishu", false);
            result.put("fallback", true);
            return result;
        }

        try {
            Map<String, Object> body = new LinkedHashMap<>();
            if (StringUtils.isNotBlank(secret)) {
                long timestampSec = System.currentTimeMillis() / 1000L;
                body.put("timestamp", String.valueOf(timestampSec));
                body.put("sign", computeFeishuSign(timestampSec, secret));
            }
            body.put("msg_type", "interactive");

            String templateColor = "blue";
            if ("CRITICAL".equalsIgnoreCase(level) || "ERROR".equalsIgnoreCase(level)) {
                templateColor = "red";
            } else if ("HIGH".equalsIgnoreCase(level) || "WARN".equalsIgnoreCase(level) || "WARNING".equalsIgnoreCase(level)) {
                templateColor = "orange";
            } else if ("RESOLVED".equalsIgnoreCase(level) || "SUCCESS".equalsIgnoreCase(level)) {
                templateColor = "green";
            }

            Map<String, Object> headerTitle = new LinkedHashMap<>();
            headerTitle.put("tag", "plain_text");
            headerTitle.put("content", StringUtils.defaultIfBlank(title, "智能告警诊断通知"));
            Map<String, Object> header = new LinkedHashMap<>();
            header.put("template", templateColor);
            header.put("title", headerTitle);

            List<Map<String, Object>> elements = new ArrayList<>();
            Map<String, Object> mdElement = new LinkedHashMap<>();
            mdElement.put("tag", "markdown");
            mdElement.put("content", StringUtils.defaultString(markdownBody, ""));
            elements.add(mdElement);

            if (StringUtils.isNotBlank(approveUrl)) {
                List<Map<String, Object>> actions = new ArrayList<>();
                Map<String, Object> approveBtn = new LinkedHashMap<>();
                approveBtn.put("tag", "button");
                approveBtn.put("type", "primary");
                approveBtn.put("text", Map.of("tag", "plain_text", "content", "✅ 批准执行"));
                approveBtn.put("url", approveUrl);
                actions.add(approveBtn);

                if (StringUtils.isNotBlank(rejectUrl)) {
                    Map<String, Object> rejectBtn = new LinkedHashMap<>();
                    rejectBtn.put("tag", "button");
                    rejectBtn.put("type", "danger");
                    rejectBtn.put("text", Map.of("tag", "plain_text", "content", "❌ 拒绝操作"));
                    rejectBtn.put("url", rejectUrl);
                    actions.add(rejectBtn);
                }
                Map<String, Object> actionBlock = new LinkedHashMap<>();
                actionBlock.put("tag", "action");
                actionBlock.put("actions", actions);
                elements.add(actionBlock);
            }

            Map<String, Object> card = new LinkedHashMap<>();
            card.put("header", header);
            card.put("elements", elements);
            body.put("card", card);

            String jsonBody = RAW_MAPPER.writeValueAsString(body);
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(webhookUrl))
                    .timeout(Duration.ofMillis(Math.max(1500, sendMsgConf.getChannelTimeoutMs())))
                    .header("Content-Type", "application/json; charset=UTF-8")
                    .POST(HttpRequest.BodyPublishers.ofString(jsonBody, StandardCharsets.UTF_8))
                    .build();

            HttpResponse<String> response = httpClientHolder.getClient()
                    .send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            boolean ok = response.statusCode() >= 200 && response.statusCode() < 300;
            if (ok && StringUtils.isNotBlank(response.body())) {
                JsonNode respJson = RAW_MAPPER.readTree(response.body());
                int code = respJson.has("code") ? respJson.get("code").asInt(-1)
                        : (respJson.has("StatusCode") ? respJson.get("StatusCode").asInt(-1) : 0);
                ok = (code == 0);
            }
            result.put("deliveredToFeishu", ok);
            result.put("fallback", false);
            if (!ok) {
                log.warn("[FeishuCard] 飞书交互卡片发送返回非成功状态: status={}, body={}", response.statusCode(), response.body());
            } else {
                log.info("[FeishuCard] 飞书交互卡片发送成功: title={}", title);
            }
        } catch (Exception e) {
            log.warn("[FeishuCard] 发送飞书交互卡片失败，已降级仅本地记录: title={}, err={}", title, e.getMessage());
            result.put("deliveredToFeishu", false);
            result.put("fallback", true);
            result.put("error", e.getMessage());
        }
        return result;
    }

    /**
     * 飞书自定义机器人 v2 官方签名算法：
     * stringToSign = timestamp + "\n" + secret
     * sign = Base64(HmacSHA256(key = stringToSign, data = ""))
     */
    public static String computeFeishuSign(long timestampSec, String secret) throws Exception {
        String stringToSign = timestampSec + "\n" + secret;
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(stringToSign.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        byte[] signData = mac.doFinal(new byte[]{});
        return Base64.getEncoder().encodeToString(signData);
    }

    private String buildFormattedText(ChannelMsgBase msgBase) {
        StringBuilder sb = new StringBuilder();
        if (StringUtils.isNotBlank(msgBase.getSubject())) {
            sb.append("【").append(msgBase.getSubject()).append("】\n");
        }
        sb.append(StringUtils.defaultString(msgBase.getContent(), ""));
        if (StringUtils.isNotBlank(msgBase.getMsgId())) {
            sb.append("\n----------------\nMsgID: ").append(msgBase.getMsgId());
        }
        if (StringUtils.isNotBlank(msgBase.getTraceId())) {
            sb.append(" | TraceID: ").append(msgBase.getTraceId());
        }
        return sb.toString();
    }
}
