package cn.bitoffer.msgcenter.service.impl;

import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.enums.PriorityEnum;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.idempotent.MsgIdempotentService;
import cn.bitoffer.msgcenter.manager.SendMsgManager;
import cn.bitoffer.msgcenter.mapper.DeadLetterMapper;
import cn.bitoffer.msgcenter.model.DeadLetterModel;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import cn.bitoffer.msgcenter.service.DeadLetterService;
import cn.bitoffer.msgcenter.tools.MsgRecordService;
import cn.bitoffer.msgcenter.utils.JSONUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.List;

/**
 * 死信查询与人工重放补偿实现：
 * 重放时重置重试计数与消息状态（FAILED -> RETRYING），清理幂等终态标记并重新投递至 retry-topic
 */
@Service
@Slf4j
public class DeadLetterServiceImpl implements DeadLetterService {

    @Autowired
    private DeadLetterMapper deadLetterMapper;

    @Autowired
    private MsgRecordService msgRecordService;

    @Autowired
    private MsgIdempotentService msgIdempotentService;

    @Autowired
    private SendMsgManager sendMsgManager;

    @Override
    public List<DeadLetterModel> listPendingDeadLetters(int limit) {
        int safeLimit = Math.max(1, Math.min(limit, 200));
        return deadLetterMapper.listByStatus(0, safeLimit);
    }

    @Override
    public void replayDeadLetter(String msgId) {
        if (StringUtils.isBlank(msgId)) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "msgId 不能为空");
        }
        DeadLetterModel dlq = deadLetterMapper.getByMsgId(msgId);
        if (dlq == null) {
            throw new BusinessException(ErrorCode.DEAD_LETTER_ERROR, "未找到对应的死信记录 msgId=" + msgId);
        }
        if (dlq.getStatus() != 0) {
            throw new BusinessException(ErrorCode.DEAD_LETTER_ERROR, "该死信记录已完成重放，禁止重复触发 msgId=" + msgId);
        }
        SendMsgReq req = JSONUtil.parseObject(dlq.getReqJson(), SendMsgReq.class);
        if (req == null) {
            throw new BusinessException(ErrorCode.DEAD_LETTER_ERROR, "死信原始请求体解析失败 msgId=" + msgId);
        }

        // CAS 抢占死信重放权（0 -> 1）
        int updated = deadLetterMapper.updateStatus(msgId, 0, 1);
        if (updated == 0) {
            throw new BusinessException(ErrorCode.DEAD_LETTER_ERROR, "死信并发重放冲突 msgId=" + msgId);
        }

        // 重置消息状态为 RETRYING 并清零重试次数，清理潜在幂等终态标记后重新投递 retry-topic
        msgIdempotentService.clearDoneMarker(msgId);
        msgRecordService.updateRetryCountAndStatus(msgId, 0, MsgStatus.Retrying);
        req.setPriority(PriorityEnum.PRIORITY_RETRY.getPriorty());
        sendMsgManager.SendToMq(req);

        log.info("[DLQ-Replay] 死信消息已触发人工重放补偿 msgId={}", msgId);
    }
}
