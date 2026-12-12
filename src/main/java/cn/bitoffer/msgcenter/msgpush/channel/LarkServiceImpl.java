package cn.bitoffer.msgcenter.msgpush.channel;

import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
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

/**
 * 飞书开放平台自定义机器人 v2 真实推送实现（支持官方 HMAC-SHA256 签名校验 + 共享 HTTP 连接池）
 */
@Service
@Slf4j
public class LarkServiceImpl implements MsgPushService {

    public static final String PROVIDER_FEISHU_WEBHOOK = "FEISHU_BOT_WEBHOOK";

    private static final ObjectMapper RAW_MAPPER = new ObjectMapper();

    @Autowired
    private SendMsgConf sendMsgConf;

    @Autowired
    private SharedHttpClientHolder httpClientHolder;

    @Autowired
    private ChannelFaultSimulator faultSimulator;

    @Override
    public void pushMsg(ChannelMsgBase msgBase) {
        faultSimulator.maybeInjectFault(PROVIDER_FEISHU_WEBHOOK);

        // 支持请求中指定自定义 Webhook URL（to 字段以 https:// 开头），否则默认走系统配置的飞书机器人 Webhook
        String webhookUrl = (msgBase.getTo() != null && msgBase.getTo().startsWith("https://"))
                ? msgBase.getTo()
                : sendMsgConf.getFeishuWebhookUrl();
        String secret = sendMsgConf.getFeishuWebhookSecret();

        if (StringUtils.isBlank(webhookUrl)) {
            throw new BusinessException(ErrorCode.PUSH_MSG_ERROR, "未配置飞书 Webhook URL，请检查 .env 配置");
        }

        String text = buildFormattedText(msgBase);
        sendFeishuTextMessage(webhookUrl, secret, text);
        msgBase.setExecutedProvider(PROVIDER_FEISHU_WEBHOOK);
        log.info("[LarkChannel] 飞书真实推送成功: msgId={}, traceId={}", msgBase.getMsgId(), msgBase.getTraceId());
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
