package cn.bitoffer.msgcenter.check.handler;

import cn.bitoffer.msgcenter.check.SendMsgCheckContext;
import cn.bitoffer.msgcenter.check.SendMsgCheckHandler;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.model.TemplateModel;
import cn.bitoffer.msgcenter.tools.RateLimitService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

/**
 * 责任链节点 4：来源方/全局两级 Lua 原子限额校验
 */
@Component
@Order(40)
@Slf4j
public class QuotaRateLimitCheckHandler implements SendMsgCheckHandler {

    @Autowired
    private RateLimitService rateLimitService;

    @Override
    public String name() {
        return "QuotaRateLimitCheckHandler";
    }

    @Override
    public void check(SendMsgCheckContext context) {
        TemplateModel tp = context.getTemplate();
        RateLimitService.RateLimitDecision decision =
                rateLimitService.checkTwoLevelQuota(tp.getSourceId(), tp.getChannel(), context.isTimerMsg());
        if (!decision.isAllowed()) {
            log.warn("[RateLimit] 前置限流拦截: sourceId={}, channel={}, timer={}, reason={}",
                    tp.getSourceId(), tp.getChannel(), context.isTimerMsg(), decision.getReason());
            throw new BusinessException(ErrorCode.RateLimit_ERROR, decision.getReason());
        }
    }
}
