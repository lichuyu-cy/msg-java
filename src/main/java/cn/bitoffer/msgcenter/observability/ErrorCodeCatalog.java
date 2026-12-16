package cn.bitoffer.msgcenter.observability;

import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ChannelCircuitBreakException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.*;

/**
 * 结构化错误码分类器、代码位置定点映射表与部署版本提供器。
 * <p>
 * - 解决什么问题：让运维 Agent 无需翻查整个代码仓库，按结构化错误码精准定位抛出模块、相关类名与排查要点，并结合部署版本信息判断是否与发布窗口重合。
 * - 为什么这样设计：将异常归类为标准枚举码（区分业务数据错误、业务配置错误与渠道技术故障），以内存静态目录对外暴露脱敏的只读映射接口。
 * - 代价是什么：新增业务错误类型时需要同步更新映射目录。
 */
@Component
public class ErrorCodeCatalog {

    private final Instant startedAt = Instant.now();

    @Value("${app.version:2.2.0-agentops}")
    private String appVersion = "2.2.0-agentops";

    @Value("${app.git-commit:local-dev}")
    private String gitCommit = "local-dev";

    private static final Map<String, Map<String, Object>> CATALOG = new LinkedHashMap<>();

    static {
        register("CHANNEL_TIMEOUT", "TECH_CHANNEL", "msgpush",
                Arrays.asList("LarkServiceImpl", "SMSServiceImpl", "EmailServiceImpl", "ChannelSentinelExecutor"),
                "下游三方渠道响应超时，核查 windowAvgLatencyMs 与主备路由状态");
        register("PROVIDER_5XX", "TECH_CHANNEL", "msgpush",
                Arrays.asList("LarkServiceImpl", "SMSServiceImpl", "EmailServiceImpl", "ChannelFaultSimulator"),
                "三方渠道返回 5xx 或网关错误，确认单通道还是主备双通道故障");
        register("CIRCUIT_OPEN", "TECH_CHANNEL", "sentinel",
                Arrays.asList("ChannelSentinelExecutor", "SentinelRuleConfig"),
                "Sentinel 熔断/流控拦截，检查通道慢调用比例或异常比例是否越界");
        register("RECEIPT_UNDELIVERED", "TECH_CHANNEL", "callback",
                Arrays.asList("DeliveryReceiptService", "LarkServiceImpl", "SMSServiceImpl"),
                "同步受理成功但异步回执未送达或丢失，核查假成功与签名过期");
        register("INVALID_RECEIVER", "BUSINESS_DATA", "check",
                Arrays.asList("TemplateCheckHandler", "ParamCheckHandler"),
                "调用方传入无效手机号/邮箱/飞书接收目标，属于业务数据问题，切勿切换主备路由");
        register("TEMPLATE_PARAM_ERROR", "BUSINESS_DATA", "check",
                Arrays.asList("TemplateCheckHandler", "TemplatePlaceholderValidator"),
                "调用方缺失模板必填占位符参数，属于业务方调用问题");
        register("TEMPLATE_OFFLINE", "BUSINESS_CONFIG", "check",
                Arrays.asList("TemplateCheckHandler", "TemplateServiceImpl", "ConfigChangelogRecorder"),
                "模板处于非 NORMAL 状态，核查 MySQL 与 Redis 一致性及近期模板变更审计");
        register("QUOTA_EXCEEDED", "BUSINESS_CONFIG", "check",
                Arrays.asList("QuotaRateLimitCheckHandler", "RateListServiceImpl", "QuotaServiceImpl"),
                "触发来源方或全局配额限流，核查两级配额配置一致性及近期配额修改记录");
        register("BLACKLIST_HIT", "BUSINESS_CONFIG", "check",
                Arrays.asList("BlacklistCheckHandler", "BlacklistServiceImpl"),
                "命中来源方或接收人黑名单，核查黑名单变更审计记录");
        register("TIMER_DELAY", "SCHEDULE", "consumer",
                Arrays.asList("TimerMsgConsumer", "TimerMsgCache", "TimerMsgResendPollTask"),
                "定时消息到期未及时扫描或积压，核查 timerLeader 选主状态与扫描阻塞");
    }

    private static void register(String code, String category, String module,
                                 List<String> classes, String hint) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("errorCode", code);
        m.put("category", category);
        m.put("module", module);
        m.put("relatedClasses", classes);
        m.put("troubleshootingHint", hint);
        CATALOG.put(code, Collections.unmodifiableMap(m));
    }

    public String classifyException(Throwable ex, String handlerName) {
        if (ex instanceof ChannelCircuitBreakException) {
            return "CIRCUIT_OPEN";
        }
        String msg = ex != null && ex.getMessage() != null ? ex.getMessage() : "";
        String lower = msg.toLowerCase();
        if (ex instanceof BusinessException) {
            int code = ((BusinessException) ex).getCode();
            if (code == ErrorCode.BLACKLIST_ERROR.getCode() || "BlacklistCheckHandler".equals(handlerName)) {
                return "BLACKLIST_HIT";
            }
            if (code == ErrorCode.RateLimit_ERROR.getCode() || "QuotaRateLimitCheckHandler".equals(handlerName)) {
                return "QUOTA_EXCEEDED";
            }
            if (code == ErrorCode.TEMPLATE_STATUS_ERROR.getCode()) {
                return "TEMPLATE_OFFLINE";
            }
            if (code == ErrorCode.PARAMS_ERROR.getCode()) {
                if (lower.contains("占位符") || lower.contains("变量") || lower.contains("placeholder")) {
                    return "TEMPLATE_PARAM_ERROR";
                }
                if (lower.contains("格式") || lower.contains("无效") || lower.contains("不合法")
                        || lower.contains("receiver") || lower.contains("invalid")) {
                    return "INVALID_RECEIVER";
                }
            }
        }
        if (lower.contains("timeout") || lower.contains("超时")) {
            return "CHANNEL_TIMEOUT";
        }
        if (lower.contains("5xx") || lower.contains("500") || lower.contains("502") || lower.contains("503")
                || lower.contains("fault") || lower.contains("forcefail") || lower.contains("强制失败")) {
            return "PROVIDER_5XX";
        }
        return "UNKNOWN";
    }

    public Map<String, Object> lookup(String errorCode) {
        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("deployVersion", getDeployVersionInfo());
        if (StringUtils.isBlank(errorCode) || "ALL".equalsIgnoreCase(errorCode.trim())) {
            resp.put("mappings", new ArrayList<>(CATALOG.values()));
            return resp;
        }
        String norm = errorCode.trim().toUpperCase();
        Map<String, Object> found = CATALOG.get(norm);
        resp.put("query", norm);
        resp.put("found", found != null);
        if (found != null) {
            resp.put("mapping", found);
        } else {
            resp.put("availableCodes", new ArrayList<>(CATALOG.keySet()));
        }
        return resp;
    }

    public Map<String, Object> getDeployVersionInfo() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("appVersion", appVersion);
        m.put("gitCommit", gitCommit);
        m.put("startedAt", startedAt.toString());
        return m;
    }
}
