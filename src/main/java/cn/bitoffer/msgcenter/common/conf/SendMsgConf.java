package cn.bitoffer.msgcenter.common.conf;

import lombok.Data;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

@Component
@Data
public class SendMsgConf {

    @Value("${send-msg-conf.mysql-as-mq:false}")
    private boolean mysqlAsMq;

    @Value("${send-msg-conf.open-cache:true}")
    private boolean openCache;

    @Value("${send-msg-conf.max-retry-count:5}")
    private int maxRetryCount;

    @Value("${send-msg-conf.retry-backoff-seconds:5,15,30,60,120}")
    private String retryBackoffSeconds;

    @Value("${send-msg-conf.channel-timeout-ms:5000}")
    private int channelTimeoutMs;

    // 可选外网出站 HTTP 代理（容器在宿主机 TUN 代理环境下访问飞书开放平台等外网 HTTPS 接口，本地/容器内网自动直连）
    @Value("${send-msg-conf.outbound-http-proxy-host:}")
    private String outboundHttpProxyHost;

    @Value("${send-msg-conf.outbound-http-proxy-port:0}")
    private int outboundHttpProxyPort;

    // 主邮箱 SMTP
    @Value("${send-msg-conf.email-account:}")
    private String emailAccount;

    @Value("${send-msg-conf.email-auth-code:}")
    private String emailAuthCode;

    @Value("${send-msg-conf.email-host:smtp.qq.com}")
    private String emailHost;

    @Value("${send-msg-conf.email-port:587}")
    private String emailPort;

    // 备用邮箱 SMTP（主邮箱故障或熔断时自动容灾切换）
    @Value("${send-msg-conf.email-backup-account:}")
    private String emailBackupAccount;

    @Value("${send-msg-conf.email-backup-auth-code:}")
    private String emailBackupAuthCode;

    @Value("${send-msg-conf.email-backup-host:smtp.qq.com}")
    private String emailBackupHost;

    @Value("${send-msg-conf.email-backup-port:587}")
    private String emailBackupPort;

    // 飞书机器人 Webhook 与签名 Secret
    @Value("${send-msg-conf.feishu-webhook-url:}")
    private String feishuWebhookUrl;

    @Value("${send-msg-conf.feishu-webhook-secret:}")
    private String feishuWebhookSecret;

    // 真实告警飞书 Webhook 与冷却期
    @Value("${send-msg-conf.alert-feishu-webhook-url:}")
    private String alertFeishuWebhookUrl;

    @Value("${send-msg-conf.alert-feishu-webhook-secret:}")
    private String alertFeishuWebhookSecret;

    @Value("${send-msg-conf.alert-cooldown-seconds:60}")
    private int alertCooldownSeconds;

    // 短信供应商模式（mock / real）与阿里云/腾讯云配置
    @Value("${send-msg-conf.sms-provider-mode:mock}")
    private String smsProviderMode;

    @Value("${send-msg-conf.aliyun-sms-access-key-id:}")
    private String aliyunSmsAccessKeyId;

    @Value("${send-msg-conf.aliyun-sms-access-key-secret:}")
    private String aliyunSmsAccessKeySecret;

    @Value("${send-msg-conf.aliyun-sms-sign-name:消息中台}")
    private String aliyunSmsSignName;

    @Value("${send-msg-conf.tencent-sms-secret-id:}")
    private String tencentSmsSecretId;

    @Value("${send-msg-conf.tencent-sms-secret-key:}")
    private String tencentSmsSecretKey;

    @Value("${send-msg-conf.tencent-sms-sdk-app-id:}")
    private String tencentSmsSdkAppId;

    @Value("${send-msg-conf.tencent-sms-sign-name:消息中台}")
    private String tencentSmsSignName;

    // 上游回调签名与自回调地址（密钥必须通过环境变量注入，严禁代码硬编码）
    @Value("${send-msg-conf.callback-sign-secret:}")
    private String callbackSignSecret;

    @Value("${send-msg-conf.self-base-url:http://127.0.0.1:8082}")
    private String selfBaseUrl;

    // 数据冷热归档保留天数
    @Value("${send-msg-conf.archive-retention-days:30}")
    private int archiveRetentionDays;

    // Snowflake 租约
    @Value("${send-msg-conf.snowflake-lease-ms:90000}")
    private long snowflakeLeaseMs;

    @Value("${send-msg-conf.snowflake-renew-interval-ms:30000}")
    private long snowflakeRenewIntervalMs;

    // Sentinel 规则阈值
    @Value("${send-msg-conf.sentinel-slow-rt-ms:1500}")
    private int sentinelSlowRtMs;

    @Value("${send-msg-conf.sentinel-slow-ratio-threshold:0.5}")
    private double sentinelSlowRatioThreshold;

    @Value("${send-msg-conf.sentinel-exception-ratio-threshold:0.4}")
    private double sentinelExceptionRatioThreshold;

    @Value("${send-msg-conf.sentinel-min-request-amount:5}")
    private int sentinelMinRequestAmount;

    @Value("${send-msg-conf.sentinel-stat-interval-ms:10000}")
    private int sentinelStatIntervalMs;

    @Value("${send-msg-conf.sentinel-degrade-time-window-sec:15}")
    private int sentinelDegradeTimeWindowSec;

    @Value("${send-msg-conf.sentinel-channel-qps-limit:200}")
    private double sentinelChannelQpsLimit;

    // 智能告警诊断 Agent Webhook 地址与看门狗开关
    @Value("${send-msg-conf.agent-webhook-url:http://127.0.0.1:8085/api/alerts/webhook}")
    private String agentWebhookUrl;

    @Value("${send-msg-conf.alert-watchdog-enabled:true}")
    private boolean alertWatchdogEnabled;

    @Value("${send-msg-conf.alert-watchdog-cooldown-ms:45000}")
    private long alertWatchdogCooldownMs;

    // 告警看门狗运行期可调阈值（供控制台参数调节与审计回滚）
    @Value("${send-msg-conf.alert-receipt-rate-min:0.80}")
    private double alertReceiptRateMin = 0.80;

    @Value("${send-msg-conf.alert-high-lag-max:50}")
    private long alertHighLagMax = 50L;

    @Value("${send-msg-conf.alert-high-e2e-ms-max:3000}")
    private long alertHighE2eMsMax = 3000L;

    @Value("${send-msg-conf.alert-reject-ratio-min:0.50}")
    private double alertRejectRatioMin = 0.50;

    @Value("${send-msg-conf.alert-timer-delay-sec-max:25}")
    private long alertTimerDelaySecMax = 25L;

    // 智能告警诊断 Agent 只读查询基址（默认从 agentWebhookUrl 推导）
    @Value("${send-msg-conf.agent-api-base-url:}")
    private String agentApiBaseUrl;

    public String resolveAgentApiBaseUrl() {
        if (agentApiBaseUrl != null && !agentApiBaseUrl.trim().isEmpty()) {
            return agentApiBaseUrl.trim().replaceAll("/+$", "");
        }
        if (agentWebhookUrl != null && agentWebhookUrl.contains("/api/")) {
            return agentWebhookUrl.substring(0, agentWebhookUrl.indexOf("/api/")).replaceAll("/+$", "");
        }
        return "http://127.0.0.1:8085";
    }

    // 飞书渠道运行模式（real=真实机器人Webhook / mock=仿真主备容灾+模拟回执，便于压测与离线评测）
    @Value("${send-msg-conf.lark-provider-mode:real}")
    private String larkProviderMode;

    @Value("${send-msg-conf.feishu-backup-webhook-url:}")
    private String feishuBackupWebhookUrl;

    @Value("${send-msg-conf.feishu-backup-webhook-secret:}")
    private String feishuBackupWebhookSecret;

    // 运维写接口内部令牌鉴权与环境开关
    @Value("${send-msg-conf.ops-internal-token:}")
    private String opsInternalToken;

    @Value("${send-msg-conf.ops-token-auth-enabled:true}")
    private boolean opsTokenAuthEnabled = true;

    @Value("${send-msg-conf.fault-injection-enabled:true}")
    private boolean faultInjectionEnabled = true;

    public long getBackoffDelaySeconds(int retryIndex) {
        List<Long> delays = getRetryBackoffDelayList();
        if (delays.isEmpty()) {
            return Math.min(300L, 5L * (1L << Math.max(0, retryIndex - 1)));
        }
        int idx = Math.max(0, Math.min(retryIndex - 1, delays.size() - 1));
        return delays.get(idx);
    }

    public List<Long> getRetryBackoffDelayList() {
        if (retryBackoffSeconds == null || retryBackoffSeconds.trim().isEmpty()) {
            return Arrays.asList(5L, 15L, 30L, 60L, 120L);
        }
        return Arrays.stream(retryBackoffSeconds.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .map(Long::parseLong)
                .collect(Collectors.toList());
    }
}
