package cn.bitoffer.msgcenter.observability;

import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.consumer.TimerMsgConsumer;
import cn.bitoffer.msgcenter.msgpush.provider.SharedHttpClientHolder;
import cn.bitoffer.msgcenter.utils.JSONUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 定时异常指标检测与告警 Webhook 推送任务（每 15 秒巡检 60s 滑动窗口指标与 Kafka Lag）
 * 命中阈值后向 agent-msg POST /api/alerts/webhook 推送标准化 RawAlert，带 45 秒本地防抖冷却。
 */
@Component
@Slf4j
public class AlertWatchdogTask {

    private static final long LOCAL_COOLDOWN_MS = 45_000L;

    private final ConcurrentHashMap<String, Long> lastAlertSentMs = new ConcurrentHashMap<>();

    @Autowired
    private SendMsgConf sendMsgConf;

    @Autowired
    private MsgMetricsCollector metricsCollector;

    @Autowired
    private KafkaLagInspector kafkaLagInspector;

    @Autowired
    private StringRedisTemplate stringRedisTemplate;

    @Autowired
    private SharedHttpClientHolder httpClientHolder;

    @Autowired(required = false)
    private TimerMsgConsumer timerMsgConsumer;

    @Autowired(required = false)
    private ErrorCodeCatalog errorCodeCatalog;

    @Autowired(required = false)
    private DimensionMetricsTracker dimensionMetricsTracker;

    @Scheduled(fixedDelayString = "${send-msg-conf.alert-watchdog-interval-ms:15000}", initialDelay = 10000)
    @SuppressWarnings("unchecked")
    public void scanAndDispatchAlerts() {
        if (!sendMsgConf.isAlertWatchdogEnabled() || StringUtils.isBlank(sendMsgConf.getAgentWebhookUrl())) {
            return;
        }

        try {
            // 1. 检查 Redis 基础设施可用性
            checkRedisAvailability();

            Map<String, Object> windowSnapshot = metricsCollector.buildWindowMetricsSnapshot(60);
            Map<String, Object> channels = (Map<String, Object>) windowSnapshot.get("channels");
            Map<String, Long> windowCallerRuns = (Map<String, Long>) windowSnapshot.get("windowCallerRunsCount");
            long windowCheckRejectedTotal = toLong(windowSnapshot.get("windowCheckRejectedTotal"));
            long windowReceivedTotal = toLong(windowSnapshot.get("windowReceivedTotal"));

            // 找出近期最活跃渠道（用于线程池背压告警归因）
            String mostActiveChannel = "ALL";
            long maxChannelActivity = 0L;
            if (channels != null) {
                for (Map.Entry<String, Object> entry : channels.entrySet()) {
                    String ch = entry.getKey();
                    Map<String, Object> cm = (Map<String, Object>) entry.getValue();
                    long succ = toLong(cm.get("windowSuccess"));
                    long fail = toLong(cm.get("windowFailed"));
                    long blocked = toLong(cm.get("windowSentinelBlocked"));
                    long dlq = toLong(cm.get("windowDlq"));
                    long expectedReceipt = toLong(cm.get("windowReceiptExpected"));
                    long totalReceipts = toLong(cm.get("windowReceiptDelivered")) + toLong(cm.get("windowReceiptUndelivered"));
                    double receiptRate = toDouble(cm.get("windowReceiptRate"), 1.0);

                    long activity = succ + fail + blocked;
                    if (activity > maxChannelActivity) {
                        maxChannelActivity = activity;
                        mostActiveChannel = ch;
                    }

                    // 2. RECEIPT_RATE_DROP: 三方假成功（HTTP成功但回执率跌破可调阈值）
                    double receiptMin = sendMsgConf.getAlertReceiptRateMin() > 0 ? sendMsgConf.getAlertReceiptRateMin() : 0.80;
                    if (succ >= 5 && (expectedReceipt >= 5 || totalReceipts > 0) && receiptRate < receiptMin) {
                        pushAlert(
                                "RECEIPT_RATE_DROP", "CHANNEL", ch, "HIGH",
                                ch + " 渠道异步回执送达率骤降",
                                String.format("近60s %s 渠道HTTP受理成功=%d，但回执送达率仅=%.2f%%（delivered=%d, undelivered=%d），疑似三方通道假成功/静默故障",
                                        ch, succ, receiptRate * 100.0,
                                        toLong(cm.get("windowReceiptDelivered")),
                                        toLong(cm.get("windowReceiptUndelivered"))),
                                cm
                        );
                    }

                    // 5. SENTINEL_CIRCUIT_BREAK / DLQ_SURGE
                    if (blocked > 0) {
                        pushAlert(
                                "SENTINEL_CIRCUIT_BREAK", "CHANNEL", ch, "HIGH",
                                ch + " 渠道触发 Sentinel 熔断/限流",
                                String.format("近60s %s 渠道 Sentinel 拦截数=%d，失败数=%d，平均耗时=%dms",
                                        ch, blocked, fail, toLong(cm.get("windowAvgLatencyMs"))),
                                cm
                        );
                    }
                    if (dlq > 0) {
                        pushAlert(
                                "DLQ_SURGE", "CHANNEL", ch, "HIGH",
                                ch + " 渠道死信队列 (DLQ) 激增",
                                String.format("近60s %s 渠道新增死信=%d，失败数=%d", ch, dlq, fail),
                                cm
                        );
                    }
                }
            }

            // 3. HIGH_TOPIC_DELAY_OR_LAG
            Map<String, Object> kafkaLag = kafkaLagInspector.inspectKafkaLag();
            long highTopicLag = toLong(kafkaLag.get("highTopicLag"));
            long highE2eAvgLatencyMs = toLong(kafkaLag.get("highE2eAvgLatencyMs"));
            long lagMax = sendMsgConf.getAlertHighLagMax() > 0 ? sendMsgConf.getAlertHighLagMax() : 50L;
            long e2eMax = sendMsgConf.getAlertHighE2eMsMax() > 0 ? sendMsgConf.getAlertHighE2eMsMax() : 3000L;
            if (highTopicLag > lagMax || highE2eAvgLatencyMs > e2eMax) {
                pushAlert(
                        "HIGH_TOPIC_DELAY_OR_LAG", "CHANNEL", mostActiveChannel, "HIGH",
                        "高优先级队列积压或端到端延迟超阈值",
                        String.format("high-topic 实时 Lag=%d，近60s 高优端到端平均耗时=%dms，活跃渠道=%s",
                                highTopicLag, highE2eAvgLatencyMs, mostActiveChannel),
                        kafkaLag
                );
            }

            // 4. THREAD_POOL_CALLER_RUNS
            if (windowCallerRuns != null) {
                for (Map.Entry<String, Long> e : windowCallerRuns.entrySet()) {
                    if (e.getValue() != null && e.getValue() > 0) {
                        String poolPriority = e.getKey().toUpperCase();
                        pushAlert(
                                "THREAD_POOL_CALLER_RUNS", "CHANNEL", mostActiveChannel, poolPriority,
                                poolPriority + " 消费线程池触发 CallerRunsPolicy 背压",
                                String.format("近60s %s 消费池触发 CallerRunsPolicy 次数=%d，最近活跃渠道=%s",
                                        poolPriority, e.getValue(), mostActiveChannel),
                                windowSnapshot
                        );
                    }
                }
            }

            // 6. CHECK_CHAIN_REJECT_SPIKE
            long denom = windowCheckRejectedTotal + windowReceivedTotal;
            double rejectMin = sendMsgConf.getAlertRejectRatioMin() > 0 ? sendMsgConf.getAlertRejectRatioMin() : 0.50;
            if (windowCheckRejectedTotal >= 10 && denom > 0 && ((double) windowCheckRejectedTotal / denom) > rejectMin) {
                Map<String, Object> suspectDims = new LinkedHashMap<>();
                Object byHandler = windowSnapshot.get("windowCheckRejectedByHandler");
                if (byHandler instanceof Map) {
                    String topHandler = null;
                    long maxCnt = 0L;
                    for (Map.Entry<?, ?> he : ((Map<?, ?>) byHandler).entrySet()) {
                        long v = toLong(he.getValue());
                        if (v > maxCnt) {
                            maxCnt = v;
                            topHandler = String.valueOf(he.getKey());
                        }
                    }
                    if (topHandler != null) {
                        suspectDims.put("handler", topHandler);
                    }
                }
                suspectDims.put("topSources", windowSnapshot.get("topRejectedSources"));
                pushAlert(
                        "CHECK_CHAIN_REJECT_SPIKE", "ACCESS", "ALL", "ALL",
                        "消息前置责任链校验拦截率突增",
                        String.format("近60s 前置校验拦截=%d，放行=%d，拦截占比=%.2f%%，拦截分布=%s",
                                windowCheckRejectedTotal, windowReceivedTotal,
                                (windowCheckRejectedTotal * 100.0 / denom),
                                byHandler),
                        windowSnapshot, suspectDims, null
                );
            }

            // 7. TIMER_DELAY_SURGE（定时消息到点未发/扫描阻塞；规避 5s Sentinel 重试瞬时行误报）
            if (timerMsgConsumer != null) {
                Map<String, Object> timerStats = timerMsgConsumer.getTimerDelayStats();
                long dueCount = toLong(timerStats.get("duePendingCount"));
                long maxDelaySec = toLong(timerStats.get("maxDelaySeconds"));
                boolean timerFaultPaused = Boolean.TRUE.equals(timerStats.get("faultPaused"));
                boolean timerLeader = !Boolean.FALSE.equals(timerStats.get("timerLeader"));
                long timerMaxSec = sendMsgConf.getAlertTimerDelaySecMax() > 0 ? sendMsgConf.getAlertTimerDelaySecMax() : 25L;
                if (dueCount > 0 && (timerFaultPaused || !timerLeader || maxDelaySec >= timerMaxSec)) {
                    pushAlert(
                            "TIMER_DELAY_SURGE", "SCHEDULE", "ALL", "ALL",
                            "定时消息到点未发延迟超阈值",
                            String.format("当前到点未发定时消息=%d条，最大延迟=%d秒，timerLeader=%s，faultPaused=%s",
                                    dueCount, maxDelaySec, timerStats.get("timerLeader"), timerFaultPaused),
                            timerStats, null, null
                    );
                }
            }
        } catch (Exception e) {
            log.warn("[AlertWatchdog] 巡检异常: {}", e.getMessage());
        }
    }

    private void checkRedisAvailability() {
        long start = System.currentTimeMillis();
        try {
            String pong = stringRedisTemplate.execute((RedisConnection conn) -> conn.ping());
            long cost = System.currentTimeMillis() - start;
            if (cost > 1500 || StringUtils.isBlank(pong)) {
                Map<String, Object> m = Map.of("pingCostMs", cost, "pong", String.valueOf(pong));
                pushAlert(
                        "REDIS_UNAVAILABLE", "INFRA", "ALL", "ALL",
                        "Redis 基础设施响应超时或异常",
                        String.format("Redis PING 耗时=%dms, pong=%s", cost, pong),
                        m
                );
            }
        } catch (Exception ex) {
            long cost = System.currentTimeMillis() - start;
            Map<String, Object> m = Map.of("pingCostMs", cost, "error", StringUtils.defaultString(ex.getMessage(), ex.getClass().getSimpleName()));
            pushAlert(
                    "REDIS_UNAVAILABLE", "INFRA", "ALL", "ALL",
                    "Redis 基础设施连接不可用",
                    "Redis PING 抛出异常: " + ex.getMessage(),
                    m
            );
        }
    }

    public void resetCooldowns() {
        lastAlertSentMs.clear();
    }

    private void pushAlert(String alertCode, String layer, String channel, String priority,
                           String title, String detail, Map<String, Object> metricsSnapshot) {
        pushAlert(alertCode, layer, channel, priority, title, detail, metricsSnapshot, null, null);
    }

    private void pushAlert(String alertCode, String layer, String channel, String priority,
                           String title, String detail, Map<String, Object> metricsSnapshot,
                           Map<String, Object> suspectDimensions, List<String> sampleMsgIds) {
        String dedupKey = alertCode + ":" + channel + ":" + priority;
        long now = System.currentTimeMillis();
        long cooldownMs = sendMsgConf.getAlertWatchdogCooldownMs() > 0
                ? sendMsgConf.getAlertWatchdogCooldownMs() : LOCAL_COOLDOWN_MS;
        Long last = lastAlertSentMs.get(dedupKey);
        if (last != null && (now - last) < cooldownMs) {
            return;
        }
        lastAlertSentMs.put(dedupKey, now);

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("alertId", "alt_" + UUID.randomUUID().toString().replace("-", "").substring(0, 16));
        payload.put("alertCode", alertCode);
        payload.put("layer", layer);
        payload.put("channel", channel);
        payload.put("priority", priority);
        payload.put("windowSec", 60);
        payload.put("occurredAt", java.time.Instant.ofEpochMilli(now).toString());
        payload.put("title", title);
        payload.put("detail", detail);
        payload.put("metricsSnapshot", metricsSnapshot);
        if (suspectDimensions != null && !suspectDimensions.isEmpty()) {
            payload.put("suspectDimensions", suspectDimensions);
        }
        if (sampleMsgIds != null && !sampleMsgIds.isEmpty()) {
            payload.put("sampleMsgIds", sampleMsgIds);
        }
        if (errorCodeCatalog != null) {
            payload.put("deployVersion", errorCodeCatalog.getDeployVersionInfo());
        }
        payload.put("timestamp", now);

        try {
            String json = JSONUtil.toJsonString(payload);
            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(sendMsgConf.getAgentWebhookUrl()))
                    .timeout(Duration.ofSeconds(3))
                    .header("Content-Type", "application/json; charset=UTF-8")
                    .POST(HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8))
                    .build();
            httpClientHolder.getClient().sendAsync(req, HttpResponse.BodyHandlers.ofString())
                    .whenComplete((resp, err) -> {
                        if (err != null) {
                            log.debug("[AlertWatchdog] 推送告警至 Agent 失败(可能 Agent 未启动): code={}, err={}",
                                    alertCode, err.getMessage());
                        } else if (resp != null && resp.statusCode() >= 300) {
                            log.warn("[AlertWatchdog] Agent 返回非2xx状态: code={}, status={}, body={}",
                                    alertCode, resp.statusCode(), resp.body());
                        } else {
                            log.info("[AlertWatchdog] 已推送异常告警至 Agent: code={}, channel={}, priority={}",
                                    alertCode, channel, priority);
                        }
                    });
        } catch (Exception e) {
            log.warn("[AlertWatchdog] 构造告警 Webhook 请求失败: {}", e.getMessage());
        }
    }

    private long toLong(Object obj) {
        if (obj instanceof Number) {
            return ((Number) obj).longValue();
        }
        return 0L;
    }

    private double toDouble(Object obj, double defaultVal) {
        if (obj instanceof Number) {
            return ((Number) obj).doubleValue();
        }
        return defaultVal;
    }
}
