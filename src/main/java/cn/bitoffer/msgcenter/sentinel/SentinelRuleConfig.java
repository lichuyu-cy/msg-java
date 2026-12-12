package cn.bitoffer.msgcenter.sentinel;

import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.constant.Constants;
import cn.bitoffer.msgcenter.enums.ChannelEnum;
import com.alibaba.csp.sentinel.slots.block.RuleConstant;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRule;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRuleManager;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRule;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRuleManager;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Configuration;

import javax.annotation.PostConstruct;
import java.util.ArrayList;
import java.util.List;

/**
 * Sentinel 三方通道限流与熔断规则集中配置
 * 为 EMAIL / SMS / LARK 三个外部通道分别配置：
 * 1. 慢调用比例熔断规则（DEGRADE_GRADE_RT）
 * 2. 异常比例熔断规则（DEGRADE_GRADE_EXCEPTION_RATIO）
 * 3. 通道出口 QPS 流控保护规则（FLOW_GRADE_QPS）
 */
@Configuration
@Slf4j
public class SentinelRuleConfig {

    @Autowired
    private SendMsgConf sendMsgConf;

    @PostConstruct
    public void initChannelRules() {
        loadRules(
                sendMsgConf.getSentinelSlowRtMs(),
                sendMsgConf.getSentinelSlowRatioThreshold(),
                sendMsgConf.getSentinelExceptionRatioThreshold(),
                sendMsgConf.getSentinelMinRequestAmount(),
                sendMsgConf.getSentinelStatIntervalMs(),
                sendMsgConf.getSentinelDegradeTimeWindowSec(),
                sendMsgConf.getSentinelChannelQpsLimit()
        );
    }

    public void loadRules(int slowRtMs,
                          double slowRatioThreshold,
                          double exceptionRatioThreshold,
                          int minRequestAmount,
                          int statIntervalMs,
                          int timeWindowSec,
                          double qpsLimit) {
        List<DegradeRule> degradeRules = new ArrayList<>();
        List<FlowRule> flowRules = new ArrayList<>();

        for (ChannelEnum channel : ChannelEnum.values()) {
            String resource = buildResourceName(channel);

            // 规则 1：慢调用比例熔断（三方网关超时变慢时快速切断，防止拖垮消费线程池）
            DegradeRule slowRule = new DegradeRule(resource);
            slowRule.setGrade(RuleConstant.DEGRADE_GRADE_RT);
            slowRule.setCount(slowRtMs);
            slowRule.setSlowRatioThreshold(slowRatioThreshold);
            slowRule.setMinRequestAmount(minRequestAmount);
            slowRule.setStatIntervalMs(statIntervalMs);
            slowRule.setTimeWindow(timeWindowSec);
            degradeRules.add(slowRule);

            // 规则 2：异常比例熔断（三方网关大面积 5xx/连接拒绝时快速熔断并转入退避重试）
            DegradeRule exRule = new DegradeRule(resource);
            exRule.setGrade(RuleConstant.DEGRADE_GRADE_EXCEPTION_RATIO);
            exRule.setCount(exceptionRatioThreshold);
            exRule.setMinRequestAmount(minRequestAmount);
            exRule.setStatIntervalMs(statIntervalMs);
            exRule.setTimeWindow(timeWindowSec);
            degradeRules.add(exRule);

            // 规则 3：出口 QPS 保护（防止积压恢复瞬间打爆三方运营商网关连接数）
            FlowRule flowRule = new FlowRule(resource);
            flowRule.setGrade(RuleConstant.FLOW_GRADE_QPS);
            flowRule.setCount(qpsLimit);
            flowRules.add(flowRule);
        }

        DegradeRuleManager.loadRules(degradeRules);
        FlowRuleManager.loadRules(flowRules);
        log.info("[Sentinel] 已加载三方通道熔断与流控规则: channels={}, slowRt={}ms(ratio={}), exRatio={}, window={}s, qps={}",
                ChannelEnum.values().length, slowRtMs, slowRatioThreshold, exceptionRatioThreshold, timeWindowSec, qpsLimit);
    }

    public static String buildResourceName(ChannelEnum channelEnum) {
        return Constants.SENTINEL_RESOURCE_CHANNEL_PREFIX + channelEnum.getCode();
    }
}
