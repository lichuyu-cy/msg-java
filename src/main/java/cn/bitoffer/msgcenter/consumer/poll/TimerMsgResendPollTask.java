package cn.bitoffer.msgcenter.consumer.poll;

import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.enums.PriorityEnum;
import cn.bitoffer.msgcenter.enums.TemplateStatus;
import cn.bitoffer.msgcenter.manager.SendMsgManager;
import cn.bitoffer.msgcenter.mapper.MsgQueueTimerMapper;
import cn.bitoffer.msgcenter.model.TemplateModel;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import cn.bitoffer.msgcenter.service.TemplateService;
import cn.bitoffer.msgcenter.tools.MsgRecordService;
import cn.bitoffer.msgcenter.utils.JSONUtil;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Component;

/**
 * 定时消息与退避重试消息到期触发投递执行器
 */
@Slf4j
@Component
public class TimerMsgResendPollTask {

    @Autowired
    private MsgQueueTimerMapper msgQueueTimerMapper;

    @Autowired
    private SendMsgManager sendMsgManager;

    @Autowired
    private SendMsgConf sendMsgConf;

    @Autowired
    private MsgRecordService msgRecordService;

    @Autowired
    private TemplateService templateService;

    @Async("timerMsgPoll")
    public void asyncHandleMsg(String reqStr) {
        SendMsgReq sendMsgReq = JSONUtil.parseObject(reqStr, SendMsgReq.class);
        if (sendMsgReq == null) {
            return;
        }
        String msgId = sendMsgReq.getMsgID();
        boolean isRetryBackoff = sendMsgReq.getPriority() == PriorityEnum.PRIORITY_RETRY.getPriorty();

        TemplateModel tp = templateService.GetTemplateWithCache(sendMsgReq.getTemplateId());
        if (tp == null || tp.getStatus() != TemplateStatus.TEMPLATE_STATUS_NORMAL.getStatus()) {
            log.warn("[TimerDispatch] 模板已失效或不存在，终止触发 msgId={}, templateId={}", msgId, sendMsgReq.getTemplateId());
            msgQueueTimerMapper.setStatus(msgId, MsgStatus.Failed.getStatus());
            if (tp != null) {
                msgRecordService.CreateOrUpdateMsgRecord(msgId, sendMsgReq, tp, MsgStatus.Failed);
            }
            return;
        }

        boolean dispatched = false;
        for (int attempt = 1; attempt <= 2; attempt++) {
            try {
                if (sendMsgConf.isMysqlAsMq()) {
                    sendMsgManager.SendToMysql(sendMsgReq);
                } else {
                    sendMsgManager.SendToMq(sendMsgReq);
                }
                dispatched = true;
                break;
            } catch (Exception e) {
                log.warn("[TimerDispatch] 第 {} 次到期投递失败 msgId={}", attempt, msgId, e);
            }
        }

        if (dispatched) {
            // 普通定时消息保障记录存在且为 PENDING；退避重试消息保持 RETRYING 状态交由消费端 CAS 抢占
            if (!isRetryBackoff) {
                msgRecordService.CreateOrUpdateMsgRecord(msgId, sendMsgReq, tp, MsgStatus.Pending);
            }
            msgQueueTimerMapper.setStatus(msgId, MsgStatus.Succeed.getStatus());
        } else {
            // 投递 MQ 瞬时失败时，重置定时表回 PENDING 交由低频兜底任务重试，避免静默丢失
            log.error("[TimerDispatch] 到期投递连续失败，回退为 PENDING 等待兜底补偿 msgId={}", msgId);
            msgQueueTimerMapper.setStatus(msgId, MsgStatus.Pending.getStatus());
        }
    }
}
