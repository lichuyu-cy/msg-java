package cn.bitoffer.msgcenter.check.handler;

import cn.bitoffer.msgcenter.check.SendMsgCheckContext;
import cn.bitoffer.msgcenter.check.SendMsgCheckHandler;
import cn.bitoffer.msgcenter.enums.PriorityEnum;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import org.apache.commons.lang3.StringUtils;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

/**
 * 责任链节点 1：参数必填与基础规范校验
 */
@Component
@Order(10)
public class ParamCheckHandler implements SendMsgCheckHandler {

    /** 10位秒级时间戳分界线（约 2286 年前的秒级时间戳均小于此值） */
    private static final long SECOND_TIMESTAMP_BOUNDARY = 10_000_000_000L;

    @Override
    public String name() {
        return "ParamCheckHandler";
    }

    @Override
    public void check(SendMsgCheckContext context) {
        SendMsgReq req = context.getReq();
        if (req == null) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "发送请求体不能为空");
        }
        if (StringUtils.isBlank(req.getTo())) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "接收方 to 不能为空");
        }
        if (StringUtils.isBlank(req.getTemplateId())) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "模板 templateId 不能为空");
        }
        // 未显式传递优先级时默认按低优先级处理；显式传递则必须在 1(低)~3(高) 范围内
        if (req.getPriority() == 0) {
            req.setPriority(PriorityEnum.PRIORITY_LOW.getPriorty());
        } else if (!PriorityEnum.isValidUserPriority(req.getPriority())) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "非法消息优先级 priority=" + req.getPriority() + "，仅允许 1(低)/2(中)/3(高)");
        }

        // 定时时间戳归一化校验（统一转为 13 位毫秒级时间戳，兼容外部传入 10 位秒级时间戳）
        if (req.getSendTimestamp() != null) {
            long rawTs = req.getSendTimestamp();
            if (rawTs <= 0) {
                throw new BusinessException(ErrorCode.PARAMS_ERROR, "定时发送时间戳 sendTimestamp 必须大于 0");
            }
            long tsMs = rawTs < SECOND_TIMESTAMP_BOUNDARY ? rawTs * 1000L : rawTs;
            req.setSendTimestamp(tsMs);
            context.setTimerMsg(true);
            context.setNormalizedSendTimestampMs(tsMs);
        } else {
            context.setTimerMsg(false);
        }
    }
}
