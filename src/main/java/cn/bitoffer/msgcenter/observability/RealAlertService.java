package cn.bitoffer.msgcenter.observability;

import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.msgpush.channel.LarkServiceImpl;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.text.SimpleDateFormat;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * 生产级实时运维告警服务（对接真实飞书机器人 + 冷却去重防告警风暴 + 内存告警历史供 Web 后台展示）
 */
@Service
@Slf4j
public class RealAlertService {

    private static final int MAX_HISTORY = 50;

    private final ConcurrentHashMap<String, Long> cooldownMap = new ConcurrentHashMap<>();
    private final Deque<AlertEvent> alertHistory = new ConcurrentLinkedDeque<>();
    private final ExecutorService alertExecutor = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "xmsg-alert-sender");
        t.setDaemon(true);
        return t;
    });

    @Autowired
    private SendMsgConf sendMsgConf;

    @Autowired
    private LarkServiceImpl larkService;

    public void alertCircuitBreak(String channel, String resource, String detail) {
        sendAlertWithCooldown(
                "CIRCUIT_BREAK:" + resource,
                "HIGH",
                "Sentinel 通道熔断/流控告警",
                String.format("通道=%s | 资源=%s | 详情=%s | TraceId=%s",
                        channel, resource, detail, StringUtils.defaultString(TraceIdContext.currentTraceId(), "NONE"))
        );
    }

    public void alertDeadLetter(String msgId, String sourceId, int channel, int retryCount, String reason) {
        sendAlertWithCooldown(
                "DLQ:" + channel + ":" + sourceId,
                "CRITICAL",
                "死信队列新增告警 (DLQ)",
                String.format("MsgID=%s | 来源=%s | 渠道=%d | 累计重试=%d | 原因=%s",
                        msgId, sourceId, channel, retryCount, StringUtils.defaultString(reason, ""))
        );
    }

    public void sendManualTestAlert(String customMessage) {
        String body = StringUtils.defaultIfBlank(customMessage, "通用消息推送系统运维告警链路连通性测试通过！");
        dispatchAlert("MANUAL_TEST", "INFO", "运维告警连通性测试", body, false);
    }

    public void sendAlertWithCooldown(String alertKey, String level, String title, String content) {
        dispatchAlert(alertKey, level, title, content, true);
    }

    private void dispatchAlert(String alertKey, String level, String title, String content, boolean enableCooldown) {
        long now = System.currentTimeMillis();
        if (enableCooldown) {
            long cooldownMs = Math.max(5, sendMsgConf.getAlertCooldownSeconds()) * 1000L;
            Long lastTime = cooldownMap.get(alertKey);
            if (lastTime != null && (now - lastTime) < cooldownMs) {
                log.debug("[Alert] 命中冷却去重，抑制重复告警 key={}", alertKey);
                return;
            }
            cooldownMap.put(alertKey, now);
        }

        AlertEvent event = new AlertEvent();
        event.setAlertKey(alertKey);
        event.setLevel(level);
        event.setTitle(title);
        event.setContent(content);
        event.setTimestamp(now);
        event.setTimeStr(new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date(now)));
        event.setDeliveredToFeishu(false);

        alertHistory.addFirst(event);
        while (alertHistory.size() > MAX_HISTORY) {
            alertHistory.pollLast();
        }

        String webhook = sendMsgConf.getAlertFeishuWebhookUrl();
        String secret = sendMsgConf.getAlertFeishuWebhookSecret();
        if (StringUtils.isBlank(webhook)) {
            log.warn("[Alert] 未配置告警飞书 Webhook，仅记录本地告警: [{}] {} - {}", level, title, content);
            return;
        }

        String formatted = String.format("🚨 [%s] %s\n时间：%s\n详情：%s", level, title, event.getTimeStr(), content);
        alertExecutor.submit(() -> {
            try {
                larkService.sendFeishuTextMessage(webhook, secret, formatted);
                event.setDeliveredToFeishu(true);
                log.info("[Alert] 真实飞书告警发送成功: title={}", title);
            } catch (Exception e) {
                log.error("[Alert] 发送飞书告警失败: title={}", title, e);
            }
        });
    }

    public void recordCardNotification(String alertKey, String level, String title, String content, boolean delivered) {
        long now = System.currentTimeMillis();
        AlertEvent event = new AlertEvent();
        event.setAlertKey(StringUtils.defaultIfBlank(alertKey, "FEISHU_CARD"));
        event.setLevel(StringUtils.defaultIfBlank(level, "INFO"));
        event.setTitle(StringUtils.defaultIfBlank(title, "Agent 诊断通知"));
        event.setContent(StringUtils.defaultString(content, ""));
        event.setTimestamp(now);
        event.setTimeStr(new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date(now)));
        event.setDeliveredToFeishu(delivered);
        alertHistory.addFirst(event);
        while (alertHistory.size() > MAX_HISTORY) {
            alertHistory.pollLast();
        }
    }

    public List<AlertEvent> listRecentAlerts() {
        return new ArrayList<>(alertHistory);
    }

    @Data
    public static class AlertEvent {
        private String alertKey;
        private String level;
        private String title;
        private String content;
        private long timestamp;
        private String timeStr;
        private boolean deliveredToFeishu;
    }
}
