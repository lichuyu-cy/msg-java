package cn.bitoffer.msgcenter.observability;

import cn.bitoffer.msgcenter.common.pool.MsgCenterAsyncPool;
import cn.bitoffer.msgcenter.enums.ChannelEnum;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Collectors;

/**
 * Micrometer + Prometheus 统一指标采集器
 * 同时暴露标准 /actuator/prometheus 指标、累计快照及近 60 秒滑动窗口快照 API（供监控看板与智能告警诊断 Agent 消费）
 */
@Component
public class MsgMetricsCollector {

    private static final int MAX_RING_SLOTS = 12; // 每 10 秒打点 1 次，保留最近 2 分钟 (120s)
    private static final int MAX_TREND_POINTS = 180; // 每 10 秒采样 1 个趋势点，覆盖最近 30 分钟 (1800s)

    @Autowired(required = false)
    private MeterRegistry meterRegistry;

    @Autowired(required = false)
    private MsgCenterAsyncPool msgCenterAsyncPool;

    @Autowired(required = false)
    @Qualifier("highMsgConsumeExecutor")
    private ThreadPoolExecutor highExecutor;

    @Autowired(required = false)
    @Qualifier("middleMsgConsumeExecutor")
    private ThreadPoolExecutor middleExecutor;

    @Autowired(required = false)
    @Qualifier("lowMsgConsumeExecutor")
    private ThreadPoolExecutor lowExecutor;

    @Autowired(required = false)
    @Qualifier("retryMsgConsumeExecutor")
    private ThreadPoolExecutor retryExecutor;

    private final Map<String, LongAdder> receivedCounters = new ConcurrentHashMap<>();
    private final Map<String, LongAdder> pushSuccessCounters = new ConcurrentHashMap<>();
    private final Map<String, LongAdder> pushFailCounters = new ConcurrentHashMap<>();
    private final Map<String, LongAdder> sentinelBlockedCounters = new ConcurrentHashMap<>();
    private final Map<String, LongAdder> dlqCounters = new ConcurrentHashMap<>();
    private final Map<String, LongAdder> receiptDeliveredCounters = new ConcurrentHashMap<>();
    private final Map<String, LongAdder> receiptUndeliveredCounters = new ConcurrentHashMap<>();
    private final Map<String, LongAdder> receiptExpectedCounters = new ConcurrentHashMap<>();
    private final Map<String, Long> firstPendingReceiptAtMs = new ConcurrentHashMap<>();
    private final Map<String, LongAdder> totalDurationMs = new ConcurrentHashMap<>();
    private final Map<String, LongAdder> durationSamples = new ConcurrentHashMap<>();

    // 前置责任链拦截统计
    private final Map<String, LongAdder> checkRejectedByHandler = new ConcurrentHashMap<>();
    private final Map<String, LongAdder> checkRejectedBySource = new ConcurrentHashMap<>();

    // 高优 Kafka 端到端耗时统计
    private final LongAdder highE2eTotalMs = new LongAdder();
    private final LongAdder highE2eSamples = new LongAdder();

    // 10 秒粒度的环形历史快照队列与 30 分钟趋势队列
    private final Deque<CumulativePoint> ringBuffer = new ConcurrentLinkedDeque<>();
    private final Deque<Map<String, Object>> trendBuffer = new ConcurrentLinkedDeque<>();
    private volatile CumulativePoint evalBaselinePoint = null;

    @PostConstruct
    public void registerPoolGauges() {
        recordRingSample();
        if (meterRegistry == null) {
            return;
        }
        registerPool("high", highExecutor);
        registerPool("middle", middleExecutor);
        registerPool("low", lowExecutor);
        registerPool("retry", retryExecutor);
    }

    private void registerPool(String name, ThreadPoolExecutor pool) {
        if (pool == null) {
            return;
        }
        Gauge.builder("xmsg_threadpool_active", pool, ThreadPoolExecutor::getActiveCount)
                .tag("pool", name).register(meterRegistry);
        Gauge.builder("xmsg_threadpool_queue_size", pool, p -> p.getQueue().size())
                .tag("pool", name).register(meterRegistry);
        Gauge.builder("xmsg_threadpool_pool_size", pool, ThreadPoolExecutor::getPoolSize)
                .tag("pool", name).register(meterRegistry);
    }

    @Scheduled(fixedRate = 10000)
    public void recordRingSample() {
        CumulativePoint point = captureCurrentPoint();
        ringBuffer.addLast(point);
        while (ringBuffer.size() > MAX_RING_SLOTS + 1) {
            ringBuffer.pollFirst();
        }
        appendTrendSample();
    }

    @SuppressWarnings("unchecked")
    private void appendTrendSample() {
        try {
            Map<String, Object> snap = buildWindowMetricsSnapshot(60);
            Map<String, Object> channels = (Map<String, Object>) snap.get("channels");
            Map<String, Object> lark = channels != null ? (Map<String, Object>) channels.get("LARK") : null;
            long nowMs = System.currentTimeMillis();
            java.time.LocalTime lt = java.time.Instant.ofEpochMilli(nowMs)
                    .atZone(java.time.ZoneId.of("Asia/Shanghai")).toLocalTime();
            String label = String.format("%02d:%02d:%02d", lt.getHour(), lt.getMinute(), lt.getSecond());
            Map<String, Object> pt = new LinkedHashMap<>();
            pt.put("ts", nowMs);
            pt.put("time", label);
            pt.put("totalSend", snap.get("windowReceivedTotal"));
            pt.put("checkRejected", snap.get("windowCheckRejectedTotal"));
            pt.put("highE2eAvgLatencyMs", snap.get("highE2eAvgLatencyMs"));
            if (lark != null) {
                pt.put("larkSuccess", lark.get("windowSuccess"));
                pt.put("larkFailed", lark.get("windowFailed"));
                pt.put("larkAvgLatencyMs", lark.get("windowAvgLatencyMs"));
                pt.put("larkReceiptRate", lark.get("windowReceiptRate"));
                pt.put("larkSentinelBlocked", lark.get("windowSentinelBlocked"));
                pt.put("larkDlq", lark.get("windowDlq"));
            }
            trendBuffer.addLast(pt);
            while (trendBuffer.size() > MAX_TREND_POINTS) {
                trendBuffer.pollFirst();
            }
        } catch (Exception ignored) {
        }
    }

    public Map<String, Object> getTrendSnapshot(int minutes) {
        int clampedMin = Math.max(1, Math.min(minutes, 30));
        int maxPoints = clampedMin * 6;
        if (trendBuffer.isEmpty()) {
            appendTrendSample();
        }
        List<Map<String, Object>> all = new ArrayList<>(trendBuffer);
        if (all.size() > maxPoints) {
            all = all.subList(all.size() - maxPoints, all.size());
        }
        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("minutes", clampedMin);
        resp.put("windowSec", 60);
        resp.put("sampleIntervalSec", 10);
        resp.put("updatedAt", java.time.Instant.now().toString());
        resp.put("points", all);
        return resp;
    }

    public void recordReceived(int channel, String type) {
        String ch = channelName(channel);
        receivedCounters.computeIfAbsent(ch, k -> new LongAdder()).increment();
        if (meterRegistry != null) {
            Counter.builder("xmsg_send_received_total").tag("channel", ch).tag("type", type)
                    .register(meterRegistry).increment();
        }
    }

    public void recordPushSuccess(ChannelEnum channelEnum, String provider, long costMs) {
        String ch = channelEnum.getCode();
        pushSuccessCounters.computeIfAbsent(ch, k -> new LongAdder()).increment();
        totalDurationMs.computeIfAbsent(ch, k -> new LongAdder()).add(costMs);
        durationSamples.computeIfAbsent(ch, k -> new LongAdder()).increment();
        if (meterRegistry != null) {
            Counter.builder("xmsg_push_success_total")
                    .tag("channel", ch)
                    .tag("provider", provider == null ? "DEFAULT" : provider)
                    .register(meterRegistry).increment();
            Timer.builder("xmsg_push_duration")
                    .tag("channel", ch)
                    .register(meterRegistry).record(costMs, TimeUnit.MILLISECONDS);
        }
    }

    public void recordReceiptExpected(ChannelEnum channelEnum) {
        if (channelEnum == null) {
            return;
        }
        String ch = channelEnum.getCode();
        receiptExpectedCounters.computeIfAbsent(ch, k -> new LongAdder()).increment();
        firstPendingReceiptAtMs.putIfAbsent(ch, System.currentTimeMillis());
    }

    public void recordPushFailure(ChannelEnum channelEnum, String reason) {
        String ch = channelEnum.getCode();
        pushFailCounters.computeIfAbsent(ch, k -> new LongAdder()).increment();
        if (meterRegistry != null) {
            Counter.builder("xmsg_push_fail_total")
                    .tag("channel", ch)
                    .tag("reason", reason == null ? "ERROR" : reason)
                    .register(meterRegistry).increment();
        }
    }

    public void recordSentinelBlocked(ChannelEnum channelEnum, String blockType) {
        String ch = channelEnum.getCode();
        sentinelBlockedCounters.computeIfAbsent(ch, k -> new LongAdder()).increment();
        if (meterRegistry != null) {
            Counter.builder("xmsg_sentinel_blocked_total")
                    .tag("channel", ch)
                    .tag("type", blockType)
                    .register(meterRegistry).increment();
        }
    }

    public void recordDlq(int channel) {
        String ch = channelName(channel);
        dlqCounters.computeIfAbsent(ch, k -> new LongAdder()).increment();
        if (meterRegistry != null) {
            Counter.builder("xmsg_dlq_total").tag("channel", ch).register(meterRegistry).increment();
        }
    }

    public void recordReceipt(int channel, boolean delivered) {
        String ch = channelName(channel);
        if (delivered) {
            receiptDeliveredCounters.computeIfAbsent(ch, k -> new LongAdder()).increment();
        } else {
            receiptUndeliveredCounters.computeIfAbsent(ch, k -> new LongAdder()).increment();
        }
        firstPendingReceiptAtMs.remove(ch);
        if (meterRegistry != null) {
            Counter.builder("xmsg_receipt_total")
                    .tag("channel", ch)
                    .tag("delivered", String.valueOf(delivered))
                    .register(meterRegistry).increment();
        }
    }

    public void recordCheckRejected(String handlerName, String sourceId) {
        String h = StringUtils.defaultIfBlank(handlerName, "UnknownHandler");
        String s = StringUtils.defaultIfBlank(sourceId, "UNKNOWN");
        checkRejectedByHandler.computeIfAbsent(h, k -> new LongAdder()).increment();
        checkRejectedBySource.computeIfAbsent(s, k -> new LongAdder()).increment();
        if (meterRegistry != null) {
            Counter.builder("xmsg_check_rejected_total")
                    .tag("handler", h)
                    .tag("source", s)
                    .register(meterRegistry).increment();
        }
    }

    public void recordHighE2eLatency(long costMs) {
        highE2eTotalMs.add(Math.max(0L, costMs));
        highE2eSamples.increment();
    }

    public Map<String, Object> buildChannelMetricsSnapshot() {
        Map<String, Object> result = new LinkedHashMap<>();
        for (ChannelEnum ch : ChannelEnum.values()) {
            String code = ch.getCode();
            long succ = getCount(pushSuccessCounters, code);
            long fail = getCount(pushFailCounters, code);
            long blocked = getCount(sentinelBlockedCounters, code);
            long samples = getCount(durationSamples, code);
            long avgMs = samples == 0 ? 0 : getCount(totalDurationMs, code) / samples;
            double rate = (succ + fail) == 0 ? 100.0 : (succ * 100.0 / (succ + fail));

            Map<String, Object> m = new LinkedHashMap<>();
            m.put("received", getCount(receivedCounters, code));
            m.put("success", succ);
            m.put("failed", fail);
            m.put("sentinelBlocked", blocked);
            m.put("dlq", getCount(dlqCounters, code));
            m.put("receiptDelivered", getCount(receiptDeliveredCounters, code));
            m.put("receiptUndelivered", getCount(receiptUndeliveredCounters, code));
            m.put("avgLatencyMs", avgMs);
            m.put("successRate", Math.round(rate * 100.0) / 100.0);
            result.put(code, m);
        }
        return result;
    }

    public Map<String, Object> buildThreadPoolSnapshot() {
        Map<String, Long> callerRuns = msgCenterAsyncPool != null
                ? msgCenterAsyncPool.getCallerRunsCounts() : Collections.emptyMap();
        Map<String, Object> pools = new LinkedHashMap<>();
        pools.put("high", poolStats(highExecutor, callerRuns.getOrDefault("high", 0L)));
        pools.put("middle", poolStats(middleExecutor, callerRuns.getOrDefault("middle", 0L)));
        pools.put("low", poolStats(lowExecutor, callerRuns.getOrDefault("low", 0L)));
        pools.put("retry", poolStats(retryExecutor, callerRuns.getOrDefault("retry", 0L)));
        return pools;
    }

    /**
     * 计算最近 windowSec 秒（默认 60s）内的滑动窗口指标快照
     */
    public Map<String, Object> buildWindowMetricsSnapshot(int windowSec) {
        int clampedWindowSec = Math.max(10, Math.min(windowSec, 120));
        long now = System.currentTimeMillis();
        CumulativePoint current = captureCurrentPoint();
        CumulativePoint baseline = findBaselinePoint(now - clampedWindowSec * 1000L);

        Map<String, Object> channels = new LinkedHashMap<>();
        long totalWindowReceived = 0L;
        for (ChannelEnum ch : ChannelEnum.values()) {
            String code = ch.getCode();
            long wReceived = delta(current.received, baseline.received, code);
            long wSucc = delta(current.pushSuccess, baseline.pushSuccess, code);
            long wFail = delta(current.pushFail, baseline.pushFail, code);
            long wBlocked = delta(current.sentinelBlocked, baseline.sentinelBlocked, code);
            long wDlq = delta(current.dlq, baseline.dlq, code);
            long wDelivered = delta(current.receiptDelivered, baseline.receiptDelivered, code);
            long wUndelivered = delta(current.receiptUndelivered, baseline.receiptUndelivered, code);
            long wExpected = delta(current.receiptExpected, baseline.receiptExpected, code);
            long wDurationMs = delta(current.totalDurationMs, baseline.totalDurationMs, code);
            long wSamples = delta(current.durationSamples, baseline.durationSamples, code);

            totalWindowReceived += wReceived;
            long wAvgLatencyMs = wSamples == 0 ? 0L : (wDurationMs / wSamples);
            double wSuccessRate = (wSucc + wFail) == 0 ? 1.0 : ((double) wSucc / (wSucc + wFail));

            double wReceiptRate;
            long totalReceipts = wDelivered + wUndelivered;
            if (totalReceipts > 0) {
                wReceiptRate = (double) wDelivered / totalReceipts;
            } else if (wSucc >= 5 && wExpected >= 5) {
                Long pendingSince = firstPendingReceiptAtMs.get(code);
                boolean waitedEnough = (pendingSince != null && (now - pendingSince) >= 5000L);
                wReceiptRate = waitedEnough ? 0.0 : 1.0;
            } else {
                wReceiptRate = 1.0;
            }

            Map<String, Object> cm = new LinkedHashMap<>();
            cm.put("windowReceived", wReceived);
            cm.put("windowSuccess", wSucc);
            cm.put("windowFailed", wFail);
            cm.put("windowSentinelBlocked", wBlocked);
            cm.put("windowDlq", wDlq);
            cm.put("windowReceiptDelivered", wDelivered);
            cm.put("windowReceiptUndelivered", wUndelivered);
            cm.put("windowReceiptExpected", wExpected);
            cm.put("windowSuccessRate", round4(wSuccessRate));
            cm.put("windowReceiptRate", round4(wReceiptRate));
            cm.put("windowAvgLatencyMs", wAvgLatencyMs);
            channels.put(code, cm);
        }

        // 线程池近窗口 CallerRunsPolicy 背压触发数与当前状态
        Map<String, Object> threadPools = new LinkedHashMap<>();
        Map<String, Long> windowCallerRuns = new LinkedHashMap<>();
        for (String poolName : Arrays.asList("high", "middle", "low", "retry")) {
            long wCr = Math.max(0L, current.callerRuns.getOrDefault(poolName, 0L)
                    - baseline.callerRuns.getOrDefault(poolName, 0L));
            windowCallerRuns.put(poolName, wCr);
            Map<String, Object> stats = poolStats(resolveExecutor(poolName), current.callerRuns.getOrDefault(poolName, 0L));
            stats.put("windowCallerRunsCount", wCr);
            threadPools.put(poolName, stats);
        }

        // 前置责任链近窗口拦截统计
        Map<String, Long> wRejectedByHandler = new LinkedHashMap<>();
        long wRejectedTotal = 0L;
        for (Map.Entry<String, Long> e : current.checkRejectedByHandler.entrySet()) {
            long d = Math.max(0L, e.getValue() - baseline.checkRejectedByHandler.getOrDefault(e.getKey(), 0L));
            if (d > 0) {
                wRejectedByHandler.put(e.getKey(), d);
                wRejectedTotal += d;
            }
        }
        List<Map<String, Object>> topRejectedSources = current.checkRejectedBySource.entrySet().stream()
                .map(e -> {
                    long d = Math.max(0L, e.getValue() - baseline.checkRejectedBySource.getOrDefault(e.getKey(), 0L));
                    return new AbstractMap.SimpleEntry<>(e.getKey(), d);
                })
                .filter(e -> e.getValue() > 0)
                .sorted((a, b) -> Long.compare(b.getValue(), a.getValue()))
                .limit(5)
                .map(e -> {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("sourceId", e.getKey());
                    m.put("rejectedCount", e.getValue());
                    return m;
                })
                .collect(Collectors.toList());

        long wHighE2eMs = Math.max(0L, current.highE2eTotalMs - baseline.highE2eTotalMs);
        long wHighE2eSamples = Math.max(0L, current.highE2eSamples - baseline.highE2eSamples);
        long highE2eAvgLatencyMs = wHighE2eSamples == 0 ? 0L : (wHighE2eMs / wHighE2eSamples);

        Map<String, Object> snapshot = new LinkedHashMap<>();
        snapshot.put("windowSec", clampedWindowSec);
        snapshot.put("timestamp", now);
        snapshot.put("channels", channels);
        snapshot.put("threadPools", threadPools);
        snapshot.put("windowCallerRunsCount", windowCallerRuns);
        snapshot.put("windowCheckRejectedTotal", wRejectedTotal);
        snapshot.put("windowReceivedTotal", totalWindowReceived);
        snapshot.put("windowCheckRejectedByHandler", wRejectedByHandler);
        snapshot.put("topRejectedSources", topRejectedSources);
        snapshot.put("highE2eAvgLatencyMs", highE2eAvgLatencyMs);
        snapshot.put("timestamp", java.time.Instant.ofEpochMilli(now).toString());
        return snapshot;
    }

    public long getWindowHighE2eAvgLatencyMs(int windowSec) {
        int clampedWindowSec = Math.max(10, Math.min(windowSec, 120));
        long now = System.currentTimeMillis();
        CumulativePoint current = captureCurrentPoint();
        CumulativePoint baseline = findBaselinePoint(now - clampedWindowSec * 1000L);
        long dMs = Math.max(0L, current.highE2eTotalMs - baseline.highE2eTotalMs);
        long dSamples = Math.max(0L, current.highE2eSamples - baseline.highE2eSamples);
        return dSamples == 0 ? 0L : (dMs / dSamples);
    }

    private ThreadPoolExecutor resolveExecutor(String poolName) {
        switch (poolName) {
            case "high": return highExecutor;
            case "middle": return middleExecutor;
            case "low": return lowExecutor;
            case "retry": return retryExecutor;
            default: return null;
        }
    }

    public void resetWindowForEval() {
        CumulativePoint nowPoint = captureCurrentPoint();
        evalBaselinePoint = nowPoint;
        ringBuffer.clear();
        ringBuffer.addLast(nowPoint);
        firstPendingReceiptAtMs.clear();
    }

    private CumulativePoint findBaselinePoint(long targetTimeMs) {
        CumulativePoint base = evalBaselinePoint;
        if (base != null && targetTimeMs < base.timestampMs) {
            return base;
        }
        CumulativePoint best = null;
        for (CumulativePoint p : ringBuffer) {
            if (p.timestampMs <= targetTimeMs) {
                best = p;
            } else {
                break;
            }
        }
        if (best != null) {
            return best;
        }
        if (base != null) {
            return base;
        }
        // 服务刚启动不足 windowSec 秒时，以最早的零基线作为起点
        return CumulativePoint.empty();
    }

    private CumulativePoint captureCurrentPoint() {
        CumulativePoint p = new CumulativePoint();
        p.timestampMs = System.currentTimeMillis();
        p.received = snapshotMap(receivedCounters);
        p.pushSuccess = snapshotMap(pushSuccessCounters);
        p.pushFail = snapshotMap(pushFailCounters);
        p.sentinelBlocked = snapshotMap(sentinelBlockedCounters);
        p.dlq = snapshotMap(dlqCounters);
        p.receiptDelivered = snapshotMap(receiptDeliveredCounters);
        p.receiptUndelivered = snapshotMap(receiptUndeliveredCounters);
        p.receiptExpected = snapshotMap(receiptExpectedCounters);
        p.totalDurationMs = snapshotMap(totalDurationMs);
        p.durationSamples = snapshotMap(durationSamples);
        p.callerRuns = msgCenterAsyncPool != null
                ? new HashMap<>(msgCenterAsyncPool.getCallerRunsCounts()) : Collections.emptyMap();
        p.checkRejectedByHandler = snapshotMap(checkRejectedByHandler);
        p.checkRejectedBySource = snapshotMap(checkRejectedBySource);
        p.highE2eTotalMs = highE2eTotalMs.sum();
        p.highE2eSamples = highE2eSamples.sum();
        return p;
    }

    private Map<String, Long> snapshotMap(Map<String, LongAdder> source) {
        Map<String, Long> copy = new HashMap<>();
        for (Map.Entry<String, LongAdder> e : source.entrySet()) {
            copy.put(e.getKey(), e.getValue().sum());
        }
        return copy;
    }

    private long delta(Map<String, Long> curr, Map<String, Long> base, String key) {
        return Math.max(0L, curr.getOrDefault(key, 0L) - base.getOrDefault(key, 0L));
    }

    private double round4(double v) {
        return Math.round(v * 10000.0) / 10000.0;
    }

    private Map<String, Object> poolStats(ThreadPoolExecutor p, long callerRunsTotal) {
        Map<String, Object> m = new LinkedHashMap<>();
        if (p == null) {
            m.put("callerRunsTotal", callerRunsTotal);
            return m;
        }
        m.put("corePoolSize", p.getCorePoolSize());
        m.put("maxPoolSize", p.getMaximumPoolSize());
        m.put("poolSize", p.getPoolSize());
        m.put("activeCount", p.getActiveCount());
        m.put("queueSize", p.getQueue().size());
        m.put("queueRemaining", p.getQueue().remainingCapacity());
        m.put("completedTaskCount", p.getCompletedTaskCount());
        m.put("callerRunsTotal", callerRunsTotal);
        return m;
    }

    private long getCount(Map<String, LongAdder> map, String key) {
        LongAdder adder = map.get(key);
        return adder == null ? 0L : adder.sum();
    }

    private String channelName(int channel) {
        ChannelEnum e = ChannelEnum.fromChannel(channel);
        return e == null ? "UNKNOWN" : e.getCode();
    }

    private static class CumulativePoint {
        long timestampMs;
        Map<String, Long> received = Collections.emptyMap();
        Map<String, Long> pushSuccess = Collections.emptyMap();
        Map<String, Long> pushFail = Collections.emptyMap();
        Map<String, Long> sentinelBlocked = Collections.emptyMap();
        Map<String, Long> dlq = Collections.emptyMap();
        Map<String, Long> receiptDelivered = Collections.emptyMap();
        Map<String, Long> receiptUndelivered = Collections.emptyMap();
        Map<String, Long> receiptExpected = Collections.emptyMap();
        Map<String, Long> totalDurationMs = Collections.emptyMap();
        Map<String, Long> durationSamples = Collections.emptyMap();
        Map<String, Long> callerRuns = Collections.emptyMap();
        Map<String, Long> checkRejectedByHandler = Collections.emptyMap();
        Map<String, Long> checkRejectedBySource = Collections.emptyMap();
        long highE2eTotalMs;
        long highE2eSamples;

        static CumulativePoint empty() {
            return new CumulativePoint();
        }
    }
}
