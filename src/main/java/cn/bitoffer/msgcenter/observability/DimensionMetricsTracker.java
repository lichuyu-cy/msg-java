package cn.bitoffer.msgcenter.observability;

import org.apache.commons.lang3.StringUtils;
import org.springframework.stereotype.Component;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Collectors;

/**
 * 多维度滑动窗口聚合统计器（按 sourceId / templateId / priority / channel 拆分）。
 * <p>
 * - 解决什么问题：原 MsgMetricsCollector 仅按渠道维度拆分，无法区分「全渠道故障」与「单一业务方/模板异常（如无效号码或误下线）」。
 * - 为什么这样设计：以 10 秒时间桶保留近 10 分钟内存聚合计数，查询时按 windowSec 动态合并，并对高基数维度设置 200 键硬上限（超出折叠至 __OTHER__ 并标记 truncated=true）防止 OOM。
 * - 代价是什么：服务重启后内存窗口清空；超过 200 个活跃业务方/模板的长尾维度会被折叠进 __OTHER__。
 */
@Component
public class DimensionMetricsTracker {

    private static final long BUCKET_MS = 10_000L;
    private static final int MAX_BUCKETS = 60; // 保留最近 600 秒
    private static final int MAX_KEYS_PER_DIM = 200;
    private static final String OTHER_KEY = "__OTHER__";

    // bucketEpoch -> dimensionName("source"|"template"|"priority"|"channel") -> key -> BucketStat
    private final ConcurrentHashMap<Long, EnumMap<DimType, ConcurrentHashMap<String, DimCounters>>> buckets =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, EnumMap<DimType, Boolean>> truncatedFlags =
            new ConcurrentHashMap<>();
    private volatile long evalResetFloorMs = 0L;

    public enum DimType {
        SOURCE("source"),
        TEMPLATE("template"),
        PRIORITY("priority"),
        CHANNEL("channel");

        private final String code;

        DimType(String code) {
            this.code = code;
        }

        public String getCode() {
            return code;
        }

        public static DimType from(String raw) {
            if (StringUtils.isBlank(raw)) return SOURCE;
            switch (raw.trim().toLowerCase()) {
                case "source":
                case "sourceid":
                    return SOURCE;
                case "template":
                case "templateid":
                    return TEMPLATE;
                case "priority":
                    return PRIORITY;
                case "channel":
                    return CHANNEL;
                default:
                    return SOURCE;
            }
        }
    }

    public void recordReceived(String sourceId, String templateId, String priority, String channel) {
        record(sourceId, templateId, priority, channel, c -> c.received.increment());
    }

    public void recordSuccess(String sourceId, String templateId, String priority, String channel, long latencyMs) {
        record(sourceId, templateId, priority, channel, c -> {
            c.success.increment();
            if (latencyMs >= 0) {
                c.latencySumMs.add(latencyMs);
                c.latencyCount.increment();
            }
        });
    }

    public void recordFailed(String sourceId, String templateId, String priority, String channel,
                             String structuredErrorCode, long latencyMs) {
        String code = StringUtils.defaultIfBlank(structuredErrorCode, "UNKNOWN");
        record(sourceId, templateId, priority, channel, c -> {
            c.failed.increment();
            c.errorCodes.computeIfAbsent(code, k -> new LongAdder()).increment();
            if (latencyMs >= 0) {
                c.latencySumMs.add(latencyMs);
                c.latencyCount.increment();
            }
        });
    }

    public void recordCheckRejected(String sourceId, String templateId, String priority, String channel,
                                    String structuredErrorCode) {
        String code = StringUtils.defaultIfBlank(structuredErrorCode, "CHECK_REJECTED");
        record(sourceId, templateId, priority, channel, c -> {
            c.failed.increment();
            c.errorCodes.computeIfAbsent(code, k -> new LongAdder()).increment();
        });
    }

    public void recordDlq(String sourceId, String templateId, String priority, String channel, String structuredErrorCode) {
        String code = StringUtils.defaultIfBlank(structuredErrorCode, "DLQ");
        record(sourceId, templateId, priority, channel, c -> {
            c.dlq.increment();
            c.errorCodes.computeIfAbsent(code, k -> new LongAdder()).increment();
        });
    }

    public void recordReceipt(String sourceId, String templateId, String priority, String channel, boolean delivered) {
        record(sourceId, templateId, priority, channel, c -> {
            if (delivered) {
                c.receiptDelivered.increment();
            } else {
                c.receiptUndelivered.increment();
                c.errorCodes.computeIfAbsent("RECEIPT_UNDELIVERED", k -> new LongAdder()).increment();
            }
        });
    }

    public Map<String, Object> queryWindow(int windowSec, String groupBy, int limit) {
        int safeWindow = Math.max(10, Math.min(windowSec, 600));
        int safeLimit = Math.max(1, Math.min(limit, 50));
        DimType dimType = DimType.from(groupBy);

        long nowMs = System.currentTimeMillis();
        long minTimeMs = Math.max(nowMs - safeWindow * 1000L, evalResetFloorMs);
        long minBucket = minTimeMs / BUCKET_MS;
        long maxBucket = nowMs / BUCKET_MS;

        Map<String, AggRow> agg = new LinkedHashMap<>();
        boolean truncated = false;

        for (Map.Entry<Long, EnumMap<DimType, ConcurrentHashMap<String, DimCounters>>> entry : buckets.entrySet()) {
            long b = entry.getKey();
            if (b < minBucket || b > maxBucket) {
                continue;
            }
            EnumMap<DimType, Boolean> truncMap = truncatedFlags.get(b);
            if (truncMap != null && Boolean.TRUE.equals(truncMap.get(dimType))) {
                truncated = true;
            }
            ConcurrentHashMap<String, DimCounters> dimMap = entry.getValue().get(dimType);
            if (dimMap == null) {
                continue;
            }
            for (Map.Entry<String, DimCounters> kv : dimMap.entrySet()) {
                AggRow row = agg.computeIfAbsent(kv.getKey(), AggRow::new);
                DimCounters c = kv.getValue();
                row.received += c.received.sum();
                row.success += c.success.sum();
                row.failed += c.failed.sum();
                row.dlq += c.dlq.sum();
                row.receiptDelivered += c.receiptDelivered.sum();
                row.receiptUndelivered += c.receiptUndelivered.sum();
                row.latencySumMs += c.latencySumMs.sum();
                row.latencyCount += c.latencyCount.sum();
                for (Map.Entry<String, LongAdder> ec : c.errorCodes.entrySet()) {
                    row.errorCodes.merge(ec.getKey(), ec.getValue().sum(), Long::sum);
                }
            }
        }

        List<AggRow> sorted = agg.values().stream()
                .sorted((a, b) -> {
                    int cmp = Long.compare(b.failed + b.dlq, a.failed + a.dlq);
                    if (cmp != 0) return cmp;
                    return Long.compare(b.received, a.received);
                })
                .collect(Collectors.toList());

        if (sorted.size() > safeLimit) {
            truncated = true;
            sorted = sorted.subList(0, safeLimit);
        }

        List<Map<String, Object>> groups = new ArrayList<>();
        for (AggRow r : sorted) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("key", r.key);
            m.put("received", r.received);
            m.put("success", r.success);
            m.put("failed", r.failed);
            m.put("dlq", r.dlq);
            long totalReceipt = r.receiptDelivered + r.receiptUndelivered;
            double receiptRate = totalReceipt > 0 ? round4((double) r.receiptDelivered / totalReceipt) : 1.0;
            m.put("receiptRate", receiptRate);
            long avgLatency = r.latencyCount > 0 ? Math.round((double) r.latencySumMs / r.latencyCount) : 0L;
            m.put("avgLatencyMs", avgLatency);
            List<Map<String, Object>> topErrors = r.errorCodes.entrySet().stream()
                    .sorted((a, b) -> Long.compare(b.getValue(), a.getValue()))
                    .limit(5)
                    .map(e -> {
                        Map<String, Object> em = new LinkedHashMap<>();
                        em.put("errorCode", e.getKey());
                        em.put("count", e.getValue());
                        return em;
                    })
                    .collect(Collectors.toList());
            m.put("topErrorCodes", topErrors);
            groups.add(m);
        }

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("windowSec", safeWindow);
        result.put("groupBy", dimType.getCode());
        result.put("truncated", truncated);
        result.put("groups", groups);
        return result;
    }

    public void resetForEval() {
        buckets.clear();
        truncatedFlags.clear();
        evalResetFloorMs = System.currentTimeMillis();
    }

    private void record(String sourceId, String templateId, String priority, String channel,
                        java.util.function.Consumer<DimCounters> updater) {
        long nowMs = System.currentTimeMillis();
        long bucketEpoch = nowMs / BUCKET_MS;
        evictOldBuckets(bucketEpoch);

        EnumMap<DimType, ConcurrentHashMap<String, DimCounters>> dimMaps = buckets.computeIfAbsent(bucketEpoch, k -> {
            EnumMap<DimType, ConcurrentHashMap<String, DimCounters>> em = new EnumMap<>(DimType.class);
            for (DimType t : DimType.values()) {
                em.put(t, new ConcurrentHashMap<>());
            }
            return em;
        });

        applyToDim(bucketEpoch, dimMaps.get(DimType.SOURCE), DimType.SOURCE, norm(sourceId), updater);
        applyToDim(bucketEpoch, dimMaps.get(DimType.TEMPLATE), DimType.TEMPLATE, norm(templateId), updater);
        applyToDim(bucketEpoch, dimMaps.get(DimType.PRIORITY), DimType.PRIORITY, norm(priority), updater);
        applyToDim(bucketEpoch, dimMaps.get(DimType.CHANNEL), DimType.CHANNEL, norm(channel), updater);
    }

    private void applyToDim(long bucketEpoch, ConcurrentHashMap<String, DimCounters> map, DimType type,
                            String key, java.util.function.Consumer<DimCounters> updater) {
        String effectiveKey = key;
        if (!map.containsKey(key) && map.size() >= MAX_KEYS_PER_DIM) {
            effectiveKey = OTHER_KEY;
            truncatedFlags.computeIfAbsent(bucketEpoch, k -> new EnumMap<>(DimType.class)).put(type, Boolean.TRUE);
        }
        DimCounters counters = map.computeIfAbsent(effectiveKey, k -> new DimCounters());
        updater.accept(counters);
    }

    private void evictOldBuckets(long currentBucket) {
        long threshold = currentBucket - MAX_BUCKETS;
        if (buckets.size() > MAX_BUCKETS + 4) {
            buckets.keySet().removeIf(k -> k < threshold);
            truncatedFlags.keySet().removeIf(k -> k < threshold);
        }
    }

    private String norm(String val) {
        return StringUtils.isBlank(val) ? "UNKNOWN" : val.trim();
    }

    private double round4(double v) {
        return Math.round(v * 10000.0) / 10000.0;
    }

    private static class DimCounters {
        final LongAdder received = new LongAdder();
        final LongAdder success = new LongAdder();
        final LongAdder failed = new LongAdder();
        final LongAdder dlq = new LongAdder();
        final LongAdder receiptDelivered = new LongAdder();
        final LongAdder receiptUndelivered = new LongAdder();
        final LongAdder latencySumMs = new LongAdder();
        final LongAdder latencyCount = new LongAdder();
        final ConcurrentHashMap<String, LongAdder> errorCodes = new ConcurrentHashMap<>();
    }

    private static class AggRow {
        final String key;
        long received;
        long success;
        long failed;
        long dlq;
        long receiptDelivered;
        long receiptUndelivered;
        long latencySumMs;
        long latencyCount;
        final Map<String, Long> errorCodes = new LinkedHashMap<>();

        AggRow(String key) {
            this.key = key;
        }
    }
}
