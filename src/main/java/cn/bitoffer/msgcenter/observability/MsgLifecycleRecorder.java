package cn.bitoffer.msgcenter.observability;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;

/**
 * 消息生命周期时间线事件记录器（旁路容错写入 MySQL + 内存兜底）。
 * <p>
 * - 解决什么问题：原 t_msg_record 仅存终态和重试次数，无法还原单条消息卡在接入、入队、消费、发送、重试、死信还是回执环节。
 * - 为什么这样设计：在全链路关键节点追加事件记录至 t_msg_lifecycle_event，所有写库操作均 try-catch 吞异常并维护内存有界缓存，严格保证时间线写入失败绝不影响发送主链路。
 * - 代价是什么：每条消息生命周期产生约 4-6 行轻量事件写入，高吞吐压测时需配合定期归档清理。
 */
@Component
@Slf4j
public class MsgLifecycleRecorder {

    public static final String EVT_RECEIVED = "RECEIVED";
    public static final String EVT_CHECK_REJECTED = "CHECK_REJECTED";
    public static final String EVT_ENQUEUED_KAFKA = "ENQUEUED_KAFKA";
    public static final String EVT_ENQUEUED_TIMER = "ENQUEUED_TIMER";
    public static final String EVT_CONSUMED = "CONSUMED";
    public static final String EVT_SENDING_STARTED = "SENDING_STARTED";
    public static final String EVT_SEND_SUCCESS = "SEND_SUCCESS";
    public static final String EVT_SEND_FAILED = "SEND_FAILED";
    public static final String EVT_RETRY_SCHEDULED = "RETRY_SCHEDULED";
    public static final String EVT_DLQ_MOVED = "DLQ_MOVED";
    public static final String EVT_RECEIPT_DELIVERED = "RECEIPT_DELIVERED";
    public static final String EVT_RECEIPT_UNDELIVERED = "RECEIPT_UNDELIVERED";

    private static final int MAX_MEMORY_MSGS = 500;

    @Autowired(required = false)
    private JdbcTemplate jdbcTemplate;

    private final ConcurrentHashMap<String, List<LifecycleEvent>> memoryCache = new ConcurrentHashMap<>();
    private final Deque<String> memoryOrder = new ConcurrentLinkedDeque<>();

    @PostConstruct
    public void initTable() {
        if (jdbcTemplate == null) {
            return;
        }
        try {
            jdbcTemplate.execute(
                    "CREATE TABLE IF NOT EXISTS t_msg_lifecycle_event (" +
                    "id BIGINT NOT NULL AUTO_INCREMENT, " +
                    "msg_id VARCHAR(64) NOT NULL, " +
                    "event_type VARCHAR(32) NOT NULL, " +
                    "error_code VARCHAR(64) DEFAULT '', " +
                    "detail VARCHAR(512) DEFAULT '', " +
                    "event_time DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3), " +
                    "PRIMARY KEY (id), " +
                    "KEY idx_msg_time (msg_id, event_time)" +
                    ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
            );
        } catch (Exception e) {
            log.warn("[LifecycleRecorder] 自动建表跳过: {}", e.getMessage());
        }
    }

    public void record(String msgId, String eventType, String errorCode, String detail) {
        if (StringUtils.isBlank(msgId) || StringUtils.isBlank(eventType)) {
            return;
        }
        String safeErr = StringUtils.left(StringUtils.defaultString(errorCode, ""), 64);
        String safeDetail = StringUtils.left(StringUtils.defaultString(detail, ""), 512);
        Instant now = Instant.now();

        // 1. 内存环形缓冲保底
        List<LifecycleEvent> list = memoryCache.computeIfAbsent(msgId, k -> {
            memoryOrder.addLast(k);
            while (memoryOrder.size() > MAX_MEMORY_MSGS) {
                String old = memoryOrder.pollFirst();
                if (old != null) {
                    memoryCache.remove(old);
                }
            }
            return Collections.synchronizedList(new ArrayList<>());
        });
        list.add(new LifecycleEvent(msgId, eventType, safeErr, safeDetail, now.toString()));

        // 2. 旁路写库（异常绝不向上抛出）
        if (jdbcTemplate != null) {
            try {
                jdbcTemplate.update(
                        "INSERT INTO t_msg_lifecycle_event (msg_id, event_type, error_code, detail, event_time) VALUES (?, ?, ?, ?, ?)",
                        msgId, eventType, safeErr, safeDetail, Timestamp.from(now)
                );
            } catch (Exception e) {
                log.debug("[LifecycleRecorder] 写入生命周期事件失败(已忽略不影响主链路) msgId={}, event={}: {}",
                        msgId, eventType, e.getMessage());
            }
        }
    }

    public List<LifecycleEvent> getTimeline(String msgId) {
        if (StringUtils.isBlank(msgId)) {
            return Collections.emptyList();
        }
        if (jdbcTemplate != null) {
            try {
                List<LifecycleEvent> rows = jdbcTemplate.query(
                        "SELECT msg_id, event_type, error_code, detail, event_time FROM t_msg_lifecycle_event " +
                        "WHERE msg_id = ? ORDER BY event_time ASC, id ASC LIMIT 100",
                        (rs, idx) -> {
                            Timestamp ts = rs.getTimestamp("event_time");
                            return new LifecycleEvent(
                                    rs.getString("msg_id"),
                                    rs.getString("event_type"),
                                    rs.getString("error_code"),
                                    rs.getString("detail"),
                                    ts != null ? ts.toInstant().toString() : ""
                            );
                        },
                        msgId
                );
                if (!rows.isEmpty()) {
                    return rows;
                }
            } catch (Exception e) {
                log.debug("[LifecycleRecorder] 查询数据库时间线失败，回退内存缓存: {}", e.getMessage());
            }
        }
        List<LifecycleEvent> mem = memoryCache.get(msgId);
        return mem != null ? new ArrayList<>(mem) : Collections.emptyList();
    }

    public void clearMemoryForEval() {
        memoryCache.clear();
        memoryOrder.clear();
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class LifecycleEvent {
        private String msgId;
        private String eventType;
        private String errorCode;
        private String detail;
        private String eventTime;
    }
}
