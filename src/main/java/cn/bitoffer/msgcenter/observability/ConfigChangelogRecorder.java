package cn.bitoffer.msgcenter.observability;

import cn.bitoffer.msgcenter.utils.JSONUtil;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import java.sql.Timestamp;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.concurrent.ConcurrentLinkedDeque;

/**
 * 运营配置变更审计记录器：双写 MySQL t_config_changelog 与进程内最近 100 条环形队列，
 * 供智能告警诊断 Agent 精确排查模板/配额/黑名单/路由变更历史。
 */
@Component
@Slf4j
public class ConfigChangelogRecorder {

    private static final int MAX_MEMORY_ENTRIES = 100;
    private static final int MAX_VAL_LEN = 2000;

    private final Deque<ChangelogEntry> recentEntries = new ConcurrentLinkedDeque<>();

    @Autowired(required = false)
    private JdbcTemplate jdbcTemplate;

    @PostConstruct
    public void ensureTableExists() {
        if (jdbcTemplate == null) {
            return;
        }
        try {
            jdbcTemplate.execute(
                    "CREATE TABLE IF NOT EXISTS `t_config_changelog` (" +
                    "`id` bigint(20) NOT NULL AUTO_INCREMENT," +
                    "`config_type` varchar(32) NOT NULL," +
                    "`biz_key` varchar(128) NOT NULL," +
                    "`before_val` varchar(2048)," +
                    "`after_val` varchar(2048)," +
                    "`operator` varchar(64) NOT NULL DEFAULT 'admin'," +
                    "`create_time` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP," +
                    "PRIMARY KEY (`id`)," +
                    "KEY `idx_cfg_time` (`create_time`)" +
                    ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='运营配置变更审计表'"
            );
        } catch (Exception e) {
            log.warn("[ConfigChangelog] 自动确认 t_config_changelog 表结构跳过: {}", e.getMessage());
        }
    }

    public void record(String configType, String bizKey, Object beforeVal, Object afterVal, String operator) {
        String beforeJson = truncate(toSummaryJson(beforeVal));
        String afterJson = truncate(toSummaryJson(afterVal));
        String op = StringUtils.defaultIfBlank(operator, "admin");
        long now = System.currentTimeMillis();

        ChangelogEntry entry = new ChangelogEntry();
        entry.setConfigType(configType);
        entry.setBizKey(bizKey);
        entry.setBeforeVal(beforeJson);
        entry.setAfterVal(afterJson);
        entry.setOperator(op);
        entry.setTimestamp(now);
        entry.setCreateTime(new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date(now)));

        recentEntries.addFirst(entry);
        while (recentEntries.size() > MAX_MEMORY_ENTRIES) {
            recentEntries.pollLast();
        }

        if (jdbcTemplate != null) {
            try {
                jdbcTemplate.update(
                        "INSERT INTO t_config_changelog (config_type, biz_key, before_val, after_val, operator, create_time) VALUES (?, ?, ?, ?, ?, ?)",
                        configType, bizKey, beforeJson, afterJson, op, new Timestamp(now)
                );
            } catch (Exception e) {
                log.warn("[ConfigChangelog] 写入 MySQL t_config_changelog 失败(已保留内存审计): type={}, key={}, err={}",
                        configType, bizKey, e.getMessage());
            }
        }
    }

    public List<ChangelogEntry> listRecent(int minutes, String configType, String bizKey) {
        long cutoffMs = System.currentTimeMillis() - Math.max(1, minutes) * 60_000L;
        if (jdbcTemplate != null) {
            try {
                StringBuilder sql = new StringBuilder(
                        "SELECT config_type, biz_key, before_val, after_val, operator, create_time " +
                        "FROM t_config_changelog WHERE create_time >= ?");
                List<Object> args = new ArrayList<>();
                args.add(new Timestamp(cutoffMs));
                if (StringUtils.isNotBlank(configType) && !"ALL_RECENT".equalsIgnoreCase(configType) && !"ALL".equalsIgnoreCase(configType)) {
                    sql.append(" AND config_type = ?");
                    args.add(configType.toUpperCase());
                }
                if (StringUtils.isNotBlank(bizKey) && !"ALL".equalsIgnoreCase(bizKey)) {
                    sql.append(" AND biz_key = ?");
                    args.add(bizKey);
                }
                sql.append(" ORDER BY id DESC LIMIT 30");
                SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
                return jdbcTemplate.query(sql.toString(), args.toArray(), (rs, rowNum) -> {
                    ChangelogEntry e = new ChangelogEntry();
                    e.setConfigType(rs.getString("config_type"));
                    e.setBizKey(rs.getString("biz_key"));
                    e.setBeforeVal(rs.getString("before_val"));
                    e.setAfterVal(rs.getString("after_val"));
                    e.setOperator(rs.getString("operator"));
                    Timestamp ts = rs.getTimestamp("create_time");
                    if (ts != null) {
                        e.setTimestamp(ts.getTime());
                        e.setCreateTime(sdf.format(ts));
                    }
                    return e;
                });
            } catch (Exception e) {
                log.warn("[ConfigChangelog] 查询 MySQL t_config_changelog 失败，回退内存队列: {}", e.getMessage());
            }
        }

        List<ChangelogEntry> result = new ArrayList<>();
        for (ChangelogEntry e : recentEntries) {
            if (e.getTimestamp() < cutoffMs) {
                continue;
            }
            if (StringUtils.isNotBlank(configType) && !"ALL_RECENT".equalsIgnoreCase(configType)
                    && !"ALL".equalsIgnoreCase(configType) && !configType.equalsIgnoreCase(e.getConfigType())) {
                continue;
            }
            if (StringUtils.isNotBlank(bizKey) && !"ALL".equalsIgnoreCase(bizKey)
                    && !bizKey.equals(e.getBizKey())) {
                continue;
            }
            result.add(e);
            if (result.size() >= 30) {
                break;
            }
        }
        return result;
    }

    private String toSummaryJson(Object val) {
        if (val == null) {
            return null;
        }
        if (val instanceof String) {
            return (String) val;
        }
        return JSONUtil.toJsonString(val);
    }

    private String truncate(String s) {
        if (s == null || s.length() <= MAX_VAL_LEN) {
            return s;
        }
        return s.substring(0, MAX_VAL_LEN);
    }

    @Data
    public static class ChangelogEntry {
        private String configType;
        private String bizKey;
        private String beforeVal;
        private String afterVal;
        private String operator;
        private long timestamp;
        private String createTime;
    }
}
