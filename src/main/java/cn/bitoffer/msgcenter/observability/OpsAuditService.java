package cn.bitoffer.msgcenter.observability;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 运维与控制台写操作统一审计服务（MySQL t_ops_audit_log + 内存回退）。
 * <p>
 * - 解决什么问题：统一记录 Agent 审批后写动作与控制台人工参数调节的完整操作轨迹（操作者、动作、目标、原值、新值、结果），并支撑按审计 ID 一键回滚到原值。
 * - 为什么这样设计：MySQL 持久化保障重启不丢失审计记录，内存队列在单测或 DB 瞬断时兜底；所有记录均做长度与敏感字段脱敏控制。
 * - 代价是什么：每次受控写操作增加一次轻量 INSERT，写库异常时降级记录内存并打告警日志。
 */
@Service
@Slf4j
public class OpsAuditService {

    private static final int MAX_MEMORY_LOGS = 200;

    @Autowired(required = false)
    private JdbcTemplate jdbcTemplate;

    private final AtomicLong memoryIdSeq = new AtomicLong(10000);
    private final Deque<AuditRecord> memoryLogs = new ConcurrentLinkedDeque<>();

    @PostConstruct
    public void initTable() {
        if (jdbcTemplate == null) {
            return;
        }
        try {
            jdbcTemplate.execute(
                    "CREATE TABLE IF NOT EXISTS t_ops_audit_log (" +
                    "id BIGINT NOT NULL AUTO_INCREMENT, " +
                    "operator VARCHAR(64) NOT NULL, " +
                    "action VARCHAR(64) NOT NULL, " +
                    "target_key VARCHAR(128) NOT NULL, " +
                    "params_summary VARCHAR(512) DEFAULT '', " +
                    "before_value TEXT, " +
                    "after_value TEXT, " +
                    "result VARCHAR(32) NOT NULL DEFAULT 'SUCCESS', " +
                    "rollback_of_id BIGINT DEFAULT NULL, " +
                    "created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3), " +
                    "PRIMARY KEY (id), " +
                    "KEY idx_ops_audit_time (created_at), " +
                    "KEY idx_ops_audit_action (action)" +
                    ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
            );
        } catch (Exception e) {
            log.warn("[OpsAudit] 自动建表跳过: {}", e.getMessage());
        }
    }

    public AuditRecord record(String operator, String action, String targetKey,
                              String paramsSummary, String beforeValue, String afterValue,
                              String result, Long rollbackOfId) {
        String op = StringUtils.left(StringUtils.defaultIfBlank(operator, "unknown"), 64);
        String act = StringUtils.left(StringUtils.defaultIfBlank(action, "UNKNOWN"), 64);
        String target = StringUtils.left(StringUtils.defaultIfBlank(targetKey, ""), 128);
        String params = StringUtils.left(maskSensitive(StringUtils.defaultString(paramsSummary, "")), 512);
        String before = maskSensitive(StringUtils.defaultString(beforeValue, ""));
        String after = maskSensitive(StringUtils.defaultString(afterValue, ""));
        String res = StringUtils.left(StringUtils.defaultIfBlank(result, "SUCCESS"), 32);
        Instant now = Instant.now();

        long id = memoryIdSeq.incrementAndGet();
        if (jdbcTemplate != null) {
            try {
                jdbcTemplate.update(
                        "INSERT INTO t_ops_audit_log (operator, action, target_key, params_summary, before_value, after_value, result, rollback_of_id, created_at) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        op, act, target, params, before, after, res, rollbackOfId, Timestamp.from(now)
                );
                Long dbId = jdbcTemplate.queryForObject("SELECT LAST_INSERT_ID()", Long.class);
                if (dbId != null && dbId > 0) {
                    id = dbId;
                }
            } catch (Exception e) {
                log.warn("[OpsAudit] 写入审计表失败，回退内存队列 action={}, target={}: {}", act, target, e.getMessage());
            }
        }

        AuditRecord rec = new AuditRecord(id, op, act, target, params, before, after, res, rollbackOfId, now.toString());
        memoryLogs.addFirst(rec);
        while (memoryLogs.size() > MAX_MEMORY_LOGS) {
            memoryLogs.pollLast();
        }
        return rec;
    }

    public List<AuditRecord> listRecent(int limit) {
        int safeLimit = Math.max(1, Math.min(limit, 100));
        if (jdbcTemplate != null) {
            try {
                List<AuditRecord> list = jdbcTemplate.query(
                        "SELECT id, operator, action, target_key, params_summary, before_value, after_value, result, rollback_of_id, created_at " +
                        "FROM t_ops_audit_log ORDER BY id DESC LIMIT ?",
                        (rs, idx) -> mapRow(rs),
                        safeLimit
                );
                if (!list.isEmpty()) {
                    return list;
                }
            } catch (Exception e) {
                log.debug("[OpsAudit] 查询审计表失败，回退内存: {}", e.getMessage());
            }
        }
        List<AuditRecord> out = new ArrayList<>();
        for (AuditRecord r : memoryLogs) {
            out.add(r);
            if (out.size() >= safeLimit) break;
        }
        return out;
    }

    public AuditRecord findById(long auditId) {
        if (jdbcTemplate != null) {
            try {
                List<AuditRecord> list = jdbcTemplate.query(
                        "SELECT id, operator, action, target_key, params_summary, before_value, after_value, result, rollback_of_id, created_at " +
                        "FROM t_ops_audit_log WHERE id = ?",
                        (rs, idx) -> mapRow(rs),
                        auditId
                );
                if (!list.isEmpty()) {
                    return list.get(0);
                }
            } catch (Exception e) {
                log.debug("[OpsAudit] 按 ID 查询审计失败，回退内存: {}", e.getMessage());
            }
        }
        for (AuditRecord r : memoryLogs) {
            if (r.getId() == auditId) {
                return r;
            }
        }
        return null;
    }

    private AuditRecord mapRow(java.sql.ResultSet rs) throws java.sql.SQLException {
        Timestamp ts = rs.getTimestamp("created_at");
        Object rbObj = rs.getObject("rollback_of_id");
        Long rbId = rbObj instanceof Number ? ((Number) rbObj).longValue() : null;
        return new AuditRecord(
                rs.getLong("id"),
                rs.getString("operator"),
                rs.getString("action"),
                rs.getString("target_key"),
                rs.getString("params_summary"),
                rs.getString("before_value"),
                rs.getString("after_value"),
                rs.getString("result"),
                rbId,
                ts != null ? ts.toInstant().toString() : ""
        );
    }

    private String maskSensitive(String raw) {
        if (StringUtils.isBlank(raw)) return "";
        return raw.replaceAll("(?i)(secret|token|password|authCode|apiKey)([\"']?\\s*[:=]\\s*[\"']?)([^\"',}\\s]+)",
                "$1$2***");
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class AuditRecord {
        private long id;
        private String operator;
        private String action;
        private String targetKey;
        private String paramsSummary;
        private String beforeValue;
        private String afterValue;
        private String result;
        private Long rollbackOfId;
        private String createdAt;
    }
}
