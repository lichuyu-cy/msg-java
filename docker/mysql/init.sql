SET NAMES utf8mb4;
SET CHARACTER SET utf8mb4;
CREATE DATABASE IF NOT EXISTS `msgcenter` DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE `msgcenter`;

CREATE TABLE IF NOT EXISTS `t_msg_record` (
    `id`            bigint(20)     NOT NULL AUTO_INCREMENT COMMENT 'ID',
    `msg_id`        varchar(256)   NOT NULL                COMMENT '消息ID(雪花算法)',
    `source_id`     varchar(256)   NOT NULL                COMMENT '业务来源ID',
    `channel`       int(10)                                COMMENT '推送渠道，1：邮件，2：短信，3：飞书',
    `subject`       varchar(256)   NOT NULL                COMMENT '消息主题',
    `to`            varchar(256)   NOT NULL                COMMENT '接收方',
    `template_id`   varchar(256)   NOT NULL                COMMENT '模板ID',
    `template_data` varchar(4096)  NOT NULL                COMMENT '模板参数JSON',
    `status`        int(10)                                COMMENT '1:Pending,2:Processing,3:Succeed,4:Failed,5:Retrying,6:Cancelled,7:Delivered,8:Undelivered',
    `retry_count`   int(10)        DEFAULT 0               COMMENT '重试次数',
    `trace_id`      varchar(64)                            COMMENT '全链路TraceId',
    `batch_id`      varchar(64)                            COMMENT '所属批量任务ID',
    `notify_url`    varchar(512)                           COMMENT '上游状态异步回调URL',
    `provider`      varchar(64)                            COMMENT '实际执行供应商标识(如QQ_PRIMARY/QQ_BACKUP/FEISHU/MOCK_SMS_PRIMARY)',
    `receipt_info`  varchar(512)                           COMMENT '三方运营商送达回执详情',
    `create_time`   datetime       NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    `modify_time`   datetime       NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '修改时间',
    PRIMARY KEY (`id`),
    UNIQUE KEY `idx_msgid` (`msg_id`),
    KEY `idx_batch_id` (`batch_id`),
    KEY `idx_trace_id` (`trace_id`),
    KEY `idx_create_time_status` (`create_time`, `status`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='消息记录表';

CREATE TABLE IF NOT EXISTS `t_msg_record_archive` (
    `id`            bigint(20)     NOT NULL AUTO_INCREMENT COMMENT '归档ID',
    `msg_id`        varchar(256)   NOT NULL                COMMENT '消息ID',
    `source_id`     varchar(256)   NOT NULL                COMMENT '业务来源ID',
    `channel`       int(10)                                COMMENT '推送渠道',
    `subject`       varchar(256)   NOT NULL                COMMENT '消息主题',
    `to`            varchar(256)   NOT NULL                COMMENT '接收方',
    `template_id`   varchar(256)   NOT NULL                COMMENT '模板ID',
    `template_data` varchar(4096)  NOT NULL                COMMENT '模板参数JSON',
    `status`        int(10)                                COMMENT '终态状态',
    `retry_count`   int(10)        DEFAULT 0               COMMENT '重试次数',
    `trace_id`      varchar(64)                            COMMENT '全链路TraceId',
    `batch_id`      varchar(64)                            COMMENT '所属批量任务ID',
    `notify_url`    varchar(512)                           COMMENT '回调URL',
    `provider`      varchar(64)                            COMMENT '执行供应商',
    `receipt_info`  varchar(512)                           COMMENT '回执详情',
    `origin_create_time` datetime                          COMMENT '原始创建时间',
    `archive_time`  datetime       NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '冷数据归档时间',
    PRIMARY KEY (`id`),
    UNIQUE KEY `idx_arch_msgid` (`msg_id`),
    KEY `idx_arch_time` (`origin_create_time`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='历史消息冷数据归档表';

CREATE TABLE IF NOT EXISTS `t_msg_template` (
    `id`              bigint(20)    NOT NULL AUTO_INCREMENT COMMENT 'ID',
    `template_id`     varchar(256)  NOT NULL                COMMENT '模板ID',
    `rel_template_id` varchar(256)  NOT NULL                COMMENT '关联三方模板ID',
    `name`            varchar(256)  NOT NULL                COMMENT '模板名称',
    `sign_name`       varchar(256)                          COMMENT '签名',
    `source_id`       varchar(256)  NOT NULL                COMMENT '业务来源ID',
    `channel`         int(10)                               COMMENT '推送渠道，1：邮件，2：短信，3：飞书',
    `subject`         varchar(256)  NOT NULL                COMMENT '消息主题',
    `content`         varchar(4096) NOT NULL                COMMENT '消息文本模板',
    `status`          int(10)                               COMMENT '状态：1待审核，2已生效，3已驳回，4已下线',
    `audit_remark`    varchar(512)                          COMMENT '审核/下线备注',
    `create_time`     datetime      NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    `modify_time`     datetime      NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '修改时间',
    PRIMARY KEY (`id`),
    UNIQUE KEY `idx_template_id` (`template_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='消息模板表';

CREATE TABLE IF NOT EXISTS `t_msg_batch_task` (
    `id`               bigint(20)    NOT NULL AUTO_INCREMENT COMMENT 'ID',
    `batch_id`         varchar(64)   NOT NULL                COMMENT '批量任务ID(雪花算法)',
    `template_id`      varchar(256)  NOT NULL                COMMENT '模板ID',
    `source_id`        varchar(256)  NOT NULL                COMMENT '来源业务ID',
    `channel`          int(10)       NOT NULL                COMMENT '推送渠道',
    `priority`         int(10)       NOT NULL                COMMENT '优先级',
    `total_count`      int(10)       NOT NULL DEFAULT 0      COMMENT '总接收人数',
    `dispatched_count` int(10)       NOT NULL DEFAULT 0      COMMENT '已拆包入队数',
    `success_count`    int(10)       NOT NULL DEFAULT 0      COMMENT '送达/受理成功数',
    `fail_count`       int(10)       NOT NULL DEFAULT 0      COMMENT '失败数',
    `status`           int(10)       NOT NULL DEFAULT 1      COMMENT '1:拆包中, 2:推送中, 3:已完成',
    `trace_id`         varchar(64)                           COMMENT '全链路TraceId',
    `create_time`      datetime      NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `modify_time`      datetime      NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`id`),
    UNIQUE KEY `idx_batch_id` (`batch_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='批量发送任务进度表';

CREATE TABLE IF NOT EXISTS `t_msg_queue_low` (
    `id`            bigint(20)    NOT NULL AUTO_INCREMENT,
    `msg_id`        varchar(256)  NOT NULL,
    `to`            varchar(256)  NOT NULL,
    `subject`       varchar(256)  NOT NULL,
    `priority`      int(10),
    `channel`       int(10),
    `template_id`   varchar(256)  NOT NULL,
    `template_data` varchar(4096) NOT NULL,
    `status`        int(10),
    `create_time`   datetime      NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `modify_time`   datetime      NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`id`),
    UNIQUE KEY `idx_msgid` (`msg_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='低优先级MySQL降级队列表';

CREATE TABLE IF NOT EXISTS `t_msg_queue_middle` (
    `id`            bigint(20)    NOT NULL AUTO_INCREMENT,
    `msg_id`        varchar(256)  NOT NULL,
    `to`            varchar(256)  NOT NULL,
    `subject`       varchar(256)  NOT NULL,
    `priority`      int(10),
    `channel`       int(10),
    `template_id`   varchar(256)  NOT NULL,
    `template_data` varchar(4096) NOT NULL,
    `status`        int(10),
    `create_time`   datetime      NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `modify_time`   datetime      NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`id`),
    UNIQUE KEY `idx_msgid` (`msg_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='中优先级MySQL降级队列表';

CREATE TABLE IF NOT EXISTS `t_msg_queue_high` (
    `id`            bigint(20)    NOT NULL AUTO_INCREMENT,
    `msg_id`        varchar(256)  NOT NULL,
    `to`            varchar(256)  NOT NULL,
    `subject`       varchar(256)  NOT NULL,
    `priority`      int(10),
    `channel`       int(10),
    `template_id`   varchar(256)  NOT NULL,
    `template_data` varchar(4096) NOT NULL,
    `status`        int(10),
    `create_time`   datetime      NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `modify_time`   datetime      NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`id`),
    UNIQUE KEY `idx_msgid` (`msg_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='高优先级MySQL降级队列表';

CREATE TABLE IF NOT EXISTS `t_msg_queue_retry` (
    `id`            bigint(20)    NOT NULL AUTO_INCREMENT,
    `msg_id`        varchar(256)  NOT NULL,
    `to`            varchar(256)  NOT NULL,
    `subject`       varchar(256)  NOT NULL,
    `priority`      int(10),
    `channel`       int(10),
    `template_id`   varchar(256)  NOT NULL,
    `template_data` varchar(4096) NOT NULL,
    `status`        int(10),
    `create_time`   datetime      NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `modify_time`   datetime      NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`id`),
    UNIQUE KEY `idx_msg_id` (`msg_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='重试MySQL降级队列表';

CREATE TABLE IF NOT EXISTS `t_msg_tmp_queue_timer` (
    `id`             bigint(20)    NOT NULL AUTO_INCREMENT COMMENT 'ID',
    `msg_id`         varchar(256)  NOT NULL                COMMENT '消息ID',
    `req`            varchar(4096) NOT NULL                COMMENT '原始请求JSON',
    `send_timestamp` bigint(20)                            COMMENT '定时触发毫秒时间戳',
    `status`         int(10)                               COMMENT '1:Pending,2:Processing,3:Succeed,4:Failed,6:Cancelled',
    `create_time`    datetime      NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `modify_time`    datetime      NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`id`),
    UNIQUE KEY `idx_msgid` (`msg_id`),
    KEY `idx_send_timestamp_status` (`send_timestamp`, `status`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='定时/退避重试消息队列表';

CREATE TABLE IF NOT EXISTS `t_global_quota` (
    `id`          bigint(20) NOT NULL AUTO_INCREMENT,
    `num`         int(10)    NOT NULL COMMENT '限额',
    `unit`        int(10)    NOT NULL COMMENT '限频窗口(毫秒)',
    `channel`     int(10)    NOT NULL COMMENT '推送渠道 1:邮件 2:短信 3:飞书',
    `create_time` datetime   NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `modify_time` datetime   NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`id`),
    UNIQUE KEY `idx_channel` (`channel`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='全局通道限额表';

CREATE TABLE IF NOT EXISTS `t_source_quota` (
    `id`          bigint(20)   NOT NULL AUTO_INCREMENT,
    `source_id`   varchar(256) NOT NULL COMMENT '来源业务ID',
    `num`         int(10)      NOT NULL COMMENT '限额',
    `unit`        int(10)      NOT NULL COMMENT '限频窗口(毫秒)',
    `channel`     int(10)      NOT NULL COMMENT '推送渠道 1:邮件 2:短信 3:飞书',
    `create_time` datetime     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `modify_time` datetime     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`id`),
    KEY `idx_sourceid_channel` (`source_id`, `channel`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='来源方渠道限额表';

CREATE TABLE IF NOT EXISTS `t_msg_dead_letter` (
    `id`           bigint(20)    NOT NULL AUTO_INCREMENT COMMENT 'ID',
    `msg_id`       varchar(256)  NOT NULL                COMMENT '消息ID',
    `source_id`    varchar(256)  NOT NULL                COMMENT '来源业务ID',
    `channel`      int(10)       NOT NULL                COMMENT '推送渠道',
    `priority`     int(10)       NOT NULL                COMMENT '原始优先级',
    `req_json`     varchar(4096) NOT NULL                COMMENT '原始请求JSON',
    `retry_count`  int(10)       NOT NULL DEFAULT 0      COMMENT '累计重试次数',
    `error_code`   varchar(64)                           COMMENT '最后错误码',
    `error_reason` varchar(1024)                         COMMENT '失败/熔断原因摘要',
    `status`       int(10)       NOT NULL DEFAULT 0      COMMENT '0:待人工处理, 1:已重放补偿',
    `create_time`  datetime      NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `modify_time`  datetime      NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`id`),
    UNIQUE KEY `idx_dlq_msgid` (`msg_id`),
    KEY `idx_dlq_status_time` (`status`, `create_time`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='死信消息归档表';

CREATE TABLE IF NOT EXISTS `t_config_changelog` (
    `id`          bigint(20)   NOT NULL AUTO_INCREMENT,
    `config_type` varchar(32)  NOT NULL COMMENT 'TEMPLATE / SOURCE_QUOTA / GLOBAL_QUOTA / BLACKLIST / ROUTE',
    `biz_key`     varchar(128) NOT NULL COMMENT '如 tpl_sms_bench / bench-sms:2 / SMS',
    `before_val`  varchar(2048)         COMMENT '变更前摘要JSON',
    `after_val`   varchar(2048)         COMMENT '变更后摘要JSON',
    `operator`    varchar(64)  NOT NULL DEFAULT 'admin',
    `create_time` datetime     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (`id`),
    KEY `idx_cfg_time` (`create_time`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='运营配置变更审计表';

-- 预置高水位配额
INSERT INTO `t_global_quota` (`num`, `unit`, `channel`) VALUES (50000, 1000, 1) ON DUPLICATE KEY UPDATE num=VALUES(num), unit=VALUES(unit);
INSERT INTO `t_global_quota` (`num`, `unit`, `channel`) VALUES (50000, 1000, 2) ON DUPLICATE KEY UPDATE num=VALUES(num), unit=VALUES(unit);
INSERT INTO `t_global_quota` (`num`, `unit`, `channel`) VALUES (50000, 1000, 3) ON DUPLICATE KEY UPDATE num=VALUES(num), unit=VALUES(unit);

INSERT INTO `t_source_quota` (`source_id`, `num`, `unit`, `channel`) VALUES ('bench-sms', 30000, 1000, 2);
INSERT INTO `t_source_quota` (`source_id`, `num`, `unit`, `channel`) VALUES ('bench-lark', 30000, 1000, 3);
INSERT INTO `t_source_quota` (`source_id`, `num`, `unit`, `channel`) VALUES ('bench-email', 30000, 1000, 1);
INSERT INTO `t_source_quota` (`source_id`, `num`, `unit`, `channel`) VALUES ('ecom-marketing', 20000, 1000, 1);
INSERT INTO `t_source_quota` (`source_id`, `num`, `unit`, `channel`) VALUES ('ecom-marketing', 20000, 1000, 2);
INSERT INTO `t_source_quota` (`source_id`, `num`, `unit`, `channel`) VALUES ('ecom-order', 20000, 1000, 3);
INSERT INTO `t_source_quota` (`source_id`, `num`, `unit`, `channel`) VALUES ('dba-monitor', 10000, 1000, 1);
INSERT INTO `t_source_quota` (`source_id`, `num`, `unit`, `channel`) VALUES ('dba-monitor', 10000, 1000, 2);
INSERT INTO `t_source_quota` (`source_id`, `num`, `unit`, `channel`) VALUES ('dba-monitor', 10000, 1000, 3);
INSERT INTO `t_source_quota` (`source_id`, `num`, `unit`, `channel`) VALUES ('db-backup', 10000, 1000, 1);

-- 预置已激活模板（基准模板 + 电商营销业务模板 + 数据库运维告警模板）
INSERT INTO `t_msg_template` (`template_id`, `rel_template_id`, `name`, `sign_name`, `source_id`, `channel`, `subject`, `content`, `status`, `audit_remark`)
VALUES
('tpl_sms_bench', 'SMS_100001', '验证码短信模板', '【消息中台】', 'bench-sms', 2, '登录验证码', '您的验证码为${code}，5分钟内有效，请勿泄露给他人。', 2, '系统预置审核通过'),
('tpl_lark_bench', 'LARK_100001', '飞书订单通知模板', '【消息中台】', 'bench-lark', 3, '订单状态通知', '您好 ${user_name}，您的订单 ${order_id} 已发货，请注意查收！', 2, '系统预置审核通过'),
('tpl_email_bench', 'EMAIL_100001', '邮件交易通知模板', '【消息中台】', 'bench-email', 1, '交易状态提醒', '尊敬的 ${user_name}：您的订单 ${order_id} 已处理完成，感谢您的使用。', 2, '系统预置审核通过'),
-- 电商营销 & 交易履约业务模板
('tpl_ecom_flash_sale_email', 'EMAIL_ECOM_201', '电商大促限时秒杀营销邮件', '【星辰优选商城】', 'ecom-marketing', 1, '【超级品牌日】${campaign_name} 限时秒杀，专属神券仅剩 ${remain_hours} 小时！', '尊敬的 ${user_name}（${vip_level}）：\n您关注的「${product_name}」已开启「${campaign_name}」限时秒杀！\n原价 ¥${origin_price}，折后到手仅 ¥${promo_price}，叠加专属券码 ${coupon_code} 再减 ¥${coupon_amount}。\n活动剩余 ${remain_hours} 小时，立即抢购：${landing_url}\n退订请回复 TD。', 2, '电商营销部审核通过'),
('tpl_ecom_coupon_expire_email', 'EMAIL_ECOM_202', '电商优惠券即将过期唤醒邮件', '【星辰优选商城】', 'ecom-marketing', 1, '【最后提醒】您的 ¥${coupon_amount} 优惠券将于 ${expire_time} 失效', '您好 ${user_name}：\n您账户中有一张「${coupon_name}」（满 ${threshold_amount} 减 ${coupon_amount} 元）即将于 ${expire_time} 过期失效。\n为您推荐热销好物「${recommend_item}」支持直接抵扣，点击一键使用：${use_url}', 2, '电商营销部审核通过'),
('tpl_ecom_order_paid_lark', 'LARK_ECOM_203', '电商大额订单成交战报（飞书群）', '【电商交易中心】', 'ecom-order', 3, '电商大额订单成交战报', '【实时战报】店铺「${shop_name}」刚刚成交一笔大额订单！\n• 订单编号：${order_id}\n• 下单客户：${user_name}（${vip_level}）\n• 购买商品：${product_name} × ${quantity}\n• 实付金额：¥${pay_amount}（优惠抵扣 ¥${discount_amount}）\n• 支付渠道：${pay_channel} | 发货仓：${warehouse}', 2, '交易运营团队审核通过'),
('tpl_ecom_cart_abandon_sms', 'SMS_ECOM_204', '电商购物车未支付召回短信', '【星辰优选】', 'ecom-marketing', 2, '购物车降价召回', '【星辰优选】${user_name}您好，您加购的「${product_name}」限时直降${drop_amount}元，为您预留库存${reserve_mins}分钟，券码${coupon_code}，回T退订。', 2, '电商营销部审核通过'),
('tpl_ecom_member_birthday_email', 'EMAIL_ECOM_205', '电商会员生日礼遇营销邮件（待审示例）', '【星辰优选商城】', 'ecom-marketing', 1, '${user_name} 生日快乐！您的专属 ${gift_points} 积分已到账', '亲爱的 ${user_name}：\n祝您生日快乐！我们已为您的会员账户发放 ${gift_points} 成长积分及 ${gift_coupon} 生日礼券，有效期至 ${expire_date}。', 1, '新建待审核，可在控制台一键演练审核流'),
-- 数据库运维 & 监控告警业务模板
('tpl_db_slow_sql_lark', 'LARK_DBA_301', '数据库慢 SQL 突发告警（飞书）', '【DBA 监控中心】', 'dba-monitor', 3, '[P1] MySQL 慢查询突发告警', '【DBA 实时监控】检测到核心库慢查询激增，请立即排查索引或执行计划！\n• 数据库实例：${db_instance}（${env}）\n• 库/表名称：${schema_name}.${table_name}\n• 耗时 / 扫描行数：${exec_time_ms} ms / 扫描 ${rows_examined} 行\n• SQL 摘要：${sql_digest}\n• 值班负责人：@${owner} | 诊断地址：${dashboard_url}', 2, 'DBA 运维委员会审核通过'),
('tpl_db_repl_lag_lark', 'LARK_DBA_302', '数据库主从复制延迟告警（飞书）', '【DBA 监控中心】', 'dba-monitor', 3, '[P0] MySQL 主从复制延迟超阈值', '【高可用告警】MySQL 主从同步延迟突破安全水位，可能影响读写分离一致性！\n• 集群名称：${cluster_name}\n• 主库 -> 从库：${master_host} -> ${slave_host}\n• 当前延迟：Seconds_Behind_Master = ${lag_seconds}s（阈值 ${threshold_seconds}s）\n• 同步线程：IO=${io_running}, SQL=${sql_running}\n• 建议处置：${action_hint}', 2, 'DBA 运维委员会审核通过'),
('tpl_db_conn_pool_email', 'EMAIL_DBA_303', '数据库连接池与锁等待巡检日报（邮件）', '【DBA 巡检平台】', 'dba-monitor', 1, '【DBA巡检日报】${cluster_name} 健康度与连接池水位报告（${report_date}）', '各位研发与 DBA 同事：\n以下为 ${report_date} 核心数据库集群「${cluster_name}」运行巡检摘要：\n1. 当前活跃连接数：${active_conns} / 最大连接数 ${max_conns}（使用率 ${usage_pct}%）\n2. 今日慢查询总数：${slow_sql_count} 条 | 死锁次数：${deadlock_count} 次\n3. InnoDB Buffer Pool 命中率：${buffer_hit_rate}%\n4. 磁盘水位：已用 ${disk_used_gb}GB / 总计 ${disk_total_gb}GB\n详细诊断报告请登录 DBA 平台查看：${report_url}', 2, 'DBA 运维委员会审核通过'),
('tpl_db_backup_report_email', 'EMAIL_DBA_304', '数据库全量备份与 Binlog 归档报告（邮件）', '【DBA 备份中心】', 'db-backup', 1, '【数据库备份通知】${db_instance} ${backup_type}备份结果：${backup_status}', 'DBA 备份运维通知：\n• 实例名称：${db_instance}\n• 备份类型：${backup_type}（${backup_tool}）\n• 执行结果：${backup_status}\n• 备份耗时：${duration_sec} 秒 | 文件体积：${backup_size_gb} GB\n• 归档路径：${oss_path}\n• Binlog 位点：${binlog_pos}', 2, 'DBA 运维委员会审核通过'),
('tpl_db_failover_sms', 'SMS_DBA_305', '数据库主库宕机自动切主紧急短信', '【DBA紧急告警】', 'dba-monitor', 2, '数据库高危故障切主告警', '【DBA紧急告警】集群${cluster_name}主库${old_master}失联，已自动切主至${new_master}，耗时${switch_sec}秒，请值班人${oncall_user}立即确认业务流量！', 2, 'DBA 运维委员会审核通过')
ON DUPLICATE KEY UPDATE name=VALUES(name), subject=VALUES(subject), content=VALUES(content), status=VALUES(status), audit_remark=VALUES(audit_remark);

-- T4/T5 扩展表：消息生命周期时间线与运维审计日志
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
