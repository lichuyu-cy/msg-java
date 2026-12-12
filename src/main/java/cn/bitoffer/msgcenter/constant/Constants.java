package cn.bitoffer.msgcenter.constant;

/**
 * 系统全局常量定义
 */
public class Constants {

    // ==================== 表名与 Kafka Topic / Group ====================
    public static final String TableNamePre_MsgQueue = "t_msg_queue_";
    public static final String Topic_Tail_MsgQueue = "-topic";

    public static final String TOPIC_HIGH = "high-topic";
    public static final String TOPIC_MIDDLE = "middle-topic";
    public static final String TOPIC_LOW = "low-topic";
    public static final String TOPIC_RETRY = "retry-topic";
    public static final String TOPIC_DLQ = "dlq-topic";

    public static final String GROUP_HIGH = "xmsg-high-group";
    public static final String GROUP_MIDDLE = "xmsg-middle-group";
    public static final String GROUP_LOW = "xmsg-low-group";
    public static final String GROUP_RETRY = "xmsg-retry-group";
    public static final String GROUP_DLQ = "xmsg-dlq-group";

    // ==================== Redis 缓存 Key 前缀 ====================
    public static final String CACHE_NULL_SENTINEL = "__NULL__";

    public static final String REDIS_KEY_TEMPLATE = "XMSG:template:";
    public static final String REDIS_KEY_SOURCE_QUOTA = "XMSG:quota:source:";
    public static final String REDIS_KEY_GLOBAL_QUOTA = "XMSG:quota:global:";
    public static final String REDIS_KEY_MES_RECORD = "XMSG:msgrecord:";

    // ==================== 黑名单与两级限流 Key ====================
    public static final String REDIS_KEY_BLACKLIST_SOURCE = "XMSG:blacklist:source";
    public static final String REDIS_KEY_BLACKLIST_TO_PREFIX = "XMSG:blacklist:to:";
    public static final String REDIS_KEY_RATE_LIMIT_COUNT = "XMSG:rate:limit";
    public static final String REDIS_KEY_RATE_LIMIT_COUNT_TIMER = "XMSG:rate:limit:timer";

    // ==================== 雪花算法 WorkerId 分配 Key ====================
    public static final String REDIS_KEY_SNOWFLAKE_WORKER_PREFIX = "XMSG:snowflake:worker:";
    public static final String REDIS_KEY_SNOWFLAKE_CURSOR = "XMSG:snowflake:cursor";

    // ==================== 定时调度与分布式锁 Key ====================
    public static final String REDIS_KEY_TIMER_BUCKETS = "XMSG:timer:buckets";
    public static final String REDIS_KEY_TIMER_LEADER_LOCK = "XMSG:lock:timer_leader";
    public static final String REDIS_KEY_MYSQL_LEADER_LOCK_PREFIX = "XMSG:lock:mysql_leader:";

    // ==================== 消费幂等 Key ====================
    public static final String REDIS_KEY_IDEMPOTENT_LOCK_PREFIX = "XMSG:idempotent:lock:";
    public static final String REDIS_KEY_IDEMPOTENT_DONE_PREFIX = "XMSG:idempotent:done:";

    // ==================== Sentinel 资源名前缀 ====================
    public static final String SENTINEL_RESOURCE_CHANNEL_PREFIX = "XMSG_PUSH_CHANNEL_";

    // ==================== 主备供应商首选路由 Key ====================
    public static final String REDIS_KEY_PREFERRED_ROUTE = "XMSG:route:preferred:";
}
