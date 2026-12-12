package cn.bitoffer.msgcenter.check.handler;

import cn.bitoffer.msgcenter.check.SendMsgCheckContext;
import cn.bitoffer.msgcenter.check.SendMsgCheckHandler;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.model.TemplateModel;
import cn.bitoffer.msgcenter.service.BlacklistService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

/**
 * 责任链节点 3：Redis 黑名单校验（单次 Lua 合并校验来源方 + 渠道接收方，压缩 50% 网络往返）
 */
@Component
@Order(30)
@Slf4j
public class BlacklistCheckHandler implements SendMsgCheckHandler {

    @Autowired
    private BlacklistService blacklistService;

    @Override
    public String name() {
        return "BlacklistCheckHandler";
    }

    @Override
    public void check(SendMsgCheckContext context) {
        TemplateModel tp = context.getTemplate();
        String to = context.getReq().getTo();

        int code = blacklistService.checkBlacklistCombined(tp.getSourceId(), tp.getChannel(), to);
        if (code == 1) {
            log.warn("[Blacklist] 来源方命中黑名单被拦截: sourceId={}", tp.getSourceId());
            throw new BusinessException(ErrorCode.BLACKLIST_ERROR, "来源方已被加入黑名单，禁止发送消息");
        }
        if (code == 2) {
            log.warn("[Blacklist] 接收方命中黑名单被拦截: channel={}, to={}", tp.getChannel(), to);
            throw new BusinessException(ErrorCode.BLACKLIST_ERROR, "接收方处于渠道黑名单中，已拦截下发");
        }
    }
}
