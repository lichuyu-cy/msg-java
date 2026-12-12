package cn.bitoffer.msgcenter.sentinel;

import cn.bitoffer.msgcenter.enums.ChannelEnum;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ChannelCircuitBreakException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.msgpush.MsgPushService;
import cn.bitoffer.msgcenter.msgpush.base.ChannelMsgBase;
import cn.bitoffer.msgcenter.observability.MsgMetricsCollector;
import cn.bitoffer.msgcenter.observability.RealAlertService;
import com.alibaba.csp.sentinel.Entry;
import com.alibaba.csp.sentinel.SphU;
import com.alibaba.csp.sentinel.Tracer;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Sentinel 通道调用保护执行器（集成 Prometheus 指标采集与实时飞书熔断告警）
 */
@Component
@Slf4j
public class ChannelSentinelExecutor {

    @Autowired(required = false)
    private MsgMetricsCollector metricsCollector;

    @Autowired(required = false)
    private RealAlertService alertService;

    public void executeWithSentinel(ChannelEnum channelEnum, MsgPushService pushService, ChannelMsgBase msgBase) {
        String resource = SentinelRuleConfig.buildResourceName(channelEnum);
        long startMs = System.currentTimeMillis();
        Entry entry = null;
        try {
            entry = SphU.entry(resource);
            pushService.pushMsg(msgBase);
            long costMs = System.currentTimeMillis() - startMs;
            if (metricsCollector != null) {
                metricsCollector.recordPushSuccess(channelEnum, msgBase.getExecutedProvider(), costMs);
                if (msgBase.getNotifyURL() != null && !msgBase.getNotifyURL().trim().isEmpty()) {
                    metricsCollector.recordReceiptExpected(channelEnum);
                }
            }
        } catch (BlockException blockEx) {
            String blockType = blockEx.getClass().getSimpleName();
            log.warn("[Sentinel] 通道触发限流或熔断拦截: resource={}, type={}", resource, blockType);
            if (metricsCollector != null) {
                metricsCollector.recordSentinelBlocked(channelEnum, blockType);
            }
            if (alertService != null) {
                alertService.alertCircuitBreak(channelEnum.getCode(), resource, blockType);
            }
            throw new ChannelCircuitBreakException(resource, blockEx);
        } catch (Throwable ex) {
            // 显式调用 Tracer.trace 上报异常，确保 DEGRADE_GRADE_EXCEPTION_RATIO 熔断器精确统计
            Tracer.trace(ex);
            if (metricsCollector != null) {
                metricsCollector.recordPushFailure(channelEnum, ex.getClass().getSimpleName());
            }
            if (ex instanceof RuntimeException) {
                throw (RuntimeException) ex;
            }
            throw new BusinessException(ErrorCode.PUSH_MSG_ERROR, "三方通道推送异常: " + ex.getMessage());
        } finally {
            if (entry != null) {
                entry.exit();
            }
        }
    }
}
