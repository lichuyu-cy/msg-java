-- T4/T5 增量迁移脚本：消息生命周期时间线事件表 + 运维写操作审计表

CREATE TABLE IF NOT EXISTS t_msg_lifecycle_event (
    id BIGINT NOT NULL AUTO_INCREMENT,
    msg_id VARCHAR(64) NOT NULL,
    event_type VARCHAR(32) NOT NULL,
    error_code VARCHAR(64) DEFAULT '',
    detail VARCHAR(512) DEFAULT '',
    event_time DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    KEY idx_msg_time (msg_id, event_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='单条消息全生命周期时间线事件表';

CREATE TABLE IF NOT EXISTS t_ops_audit_log (
    id BIGINT NOT NULL AUTO_INCREMENT,
    operator VARCHAR(64) NOT NULL,
    action VARCHAR(64) NOT NULL,
    target_key VARCHAR(128) NOT NULL,
    params_summary VARCHAR(512) DEFAULT '',
    before_value TEXT,
    after_value TEXT,
    result VARCHAR(32) NOT NULL DEFAULT 'SUCCESS',
    rollback_of_id BIGINT DEFAULT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    KEY idx_ops_audit_time (created_at),
    KEY idx_ops_audit_action (action)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='运维与控制台写操作统一审计及回滚表';
