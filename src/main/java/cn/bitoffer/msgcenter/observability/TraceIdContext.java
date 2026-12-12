package cn.bitoffer.msgcenter.observability;

import org.apache.commons.lang3.StringUtils;
import org.slf4j.MDC;

import java.util.UUID;

/**
 * 全链路 TraceId 上下文工具（打通 HTTP 入口 -> MDC 日志 -> Kafka 消息体 -> 异步消费线程池 -> 定时表/死信表）
 */
public final class TraceIdContext {

    public static final String MDC_KEY = "traceId";
    public static final String HEADER_TRACE_ID = "X-Trace-Id";
    public static final String HEADER_ALT_TRACE_ID = "Trace-ID";

    private TraceIdContext() {
    }

    public static String currentTraceId() {
        return MDC.get(MDC_KEY);
    }

    public static String getOrCreate() {
        String existing = MDC.get(MDC_KEY);
        if (StringUtils.isNotBlank(existing)) {
            return existing;
        }
        String fresh = newTraceId();
        MDC.put(MDC_KEY, fresh);
        return fresh;
    }

    public static String newTraceId() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 16);
    }

    public static void set(String traceId) {
        if (StringUtils.isNotBlank(traceId)) {
            MDC.put(MDC_KEY, traceId);
        }
    }

    public static void clear() {
        MDC.remove(MDC_KEY);
    }

    public static void runWithTraceId(String traceId, Runnable task) {
        String prev = MDC.get(MDC_KEY);
        try {
            MDC.put(MDC_KEY, StringUtils.isNotBlank(traceId) ? traceId : newTraceId());
            task.run();
        } finally {
            if (prev == null) {
                MDC.remove(MDC_KEY);
            } else {
                MDC.put(MDC_KEY, prev);
            }
        }
    }
}
