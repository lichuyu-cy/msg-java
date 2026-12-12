package cn.bitoffer.msgcenter.msgpush.provider;

import lombok.Data;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 供应商运行时故障/慢调用注入器（供 Web 运营后台演练“主备供应商容灾切换”与“Sentinel 慢调用/异常比例熔断”）
 */
@Component
public class ChannelFaultSimulator {

    private final Map<String, FaultRule> rules = new ConcurrentHashMap<>();

    public void setRule(String providerName, boolean forceFail, long latencyMs) {
        setRule(providerName, forceFail, latencyMs, false, false);
    }

    public void setRule(String providerName, boolean forceFail, long latencyMs,
                        boolean dropReceipt, boolean forceUndelivered) {
        if (!forceFail && latencyMs <= 0 && !dropReceipt && !forceUndelivered) {
            rules.remove(providerName);
            return;
        }
        FaultRule rule = new FaultRule();
        rule.setForceFail(forceFail);
        rule.setLatencyMs(Math.max(0L, latencyMs));
        rule.setDropReceipt(dropReceipt);
        rule.setForceUndelivered(forceUndelivered);
        rules.put(providerName, rule);
    }

    public FaultRule getRule(String providerName) {
        return providerName == null ? null : rules.get(providerName);
    }

    public Map<String, FaultRule> getAllRules() {
        return rules;
    }

    public void maybeInjectFault(String providerName) {
        FaultRule rule = rules.get(providerName);
        if (rule == null) {
            return;
        }
        if (rule.getLatencyMs() > 0) {
            try {
                Thread.sleep(rule.getLatencyMs());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (rule.isForceFail()) {
            throw new RuntimeException("[FaultSimulator] 人工演练注入故障: provider=" + providerName);
        }
    }

    @Data
    public static class FaultRule {
        private boolean forceFail;
        private long latencyMs;
        private boolean dropReceipt;
        private boolean forceUndelivered;
    }
}
