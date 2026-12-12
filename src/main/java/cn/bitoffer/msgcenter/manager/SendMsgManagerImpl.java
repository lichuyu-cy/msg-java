package cn.bitoffer.msgcenter.manager;

import cn.bitoffer.msgcenter.constant.Constants;
import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.enums.PriorityEnum;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.id.SnowflakeIdGenerator;
import cn.bitoffer.msgcenter.mapper.MsgQueueMapper;
import cn.bitoffer.msgcenter.mapper.MsgQueueTimerMapper;
import cn.bitoffer.msgcenter.model.MsgQueueModel;
import cn.bitoffer.msgcenter.model.MsgQueueTimerModel;
import cn.bitoffer.msgcenter.model.dto.DeadLetterMsgDTO;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import cn.bitoffer.msgcenter.redis.TimerMsgCache;
import cn.bitoffer.msgcenter.utils.JSONUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import org.springframework.util.concurrent.ListenableFutureCallback;

import java.util.concurrent.TimeUnit;

@Service
@Slf4j
public class SendMsgManagerImpl implements SendMsgManager {

    private static final long KAFKA_SEND_TIMEOUT_SECONDS = 5L;

    @Autowired
    private MsgQueueMapper msgQueueMapper;

    @Autowired
    private MsgQueueTimerMapper msgQueueTimerMapper;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private TimerMsgCache timerMsgCache;

    @Autowired
    private SnowflakeIdGenerator snowflakeIdGenerator;

    @Override
    public String SendToMysql(SendMsgReq sendMsgReq) {
        if (StringUtils.isBlank(sendMsgReq.getMsgID())) {
            sendMsgReq.setMsgID(snowflakeIdGenerator.nextIdStr());
        }

        MsgQueueModel newMsgModel = new MsgQueueModel();
        newMsgModel.setMsgId(sendMsgReq.getMsgID());
        newMsgModel.setSubject(sendMsgReq.getSubject());
        newMsgModel.setTo(sendMsgReq.getTo());
        newMsgModel.setPriority(sendMsgReq.getPriority());
        newMsgModel.setTemplateId(sendMsgReq.getTemplateId());
        newMsgModel.setTemplateData(sendMsgReq.getTemplateData() == null ? "{}" : JSONUtil.toJsonString(sendMsgReq.getTemplateData()));
        newMsgModel.setStatus(MsgStatus.Pending.getStatus());

        String tableName = Constants.TableNamePre_MsgQueue + PriorityEnum.GetPriorityStr(sendMsgReq.getPriority());
        try {
            msgQueueMapper.save(tableName, newMsgModel);
        } catch (Exception e) {
            log.error("[SendToMysql] 存储优先级消息失败 msgId={}, table={}", newMsgModel.getMsgId(), tableName, e);
            throw new BusinessException(ErrorCode.SYSTEM_ERROR, "写入 MySQL 缓冲队列失败");
        }
        return sendMsgReq.getMsgID();
    }

    @Override
    public String SendToMq(SendMsgReq sendMsgReq) {
        if (StringUtils.isBlank(sendMsgReq.getMsgID())) {
            sendMsgReq.setMsgID(snowflakeIdGenerator.nextIdStr());
        }

        String msgId = sendMsgReq.getMsgID();
        String mqData = JSONUtil.toJsonString(sendMsgReq);
        String topic = PriorityEnum.GetPriorityStr(sendMsgReq.getPriority()) + Constants.Topic_Tail_MsgQueue;

        // 异步非阻塞投递：让 Kafka Producer 配合 linger.ms + batch-size + lz4 充分攒批，消除 Tomcat 线程同步阻塞；
        // 极端 Broker 不可达时在失败回调中降级写入 MySQL 缓冲表兜底防丢
        kafkaTemplate.send(topic, msgId, mqData).addCallback(new ListenableFutureCallback<SendResult<String, String>>() {
            @Override
            public void onSuccess(SendResult<String, String> result) {
                log.debug("[SendToMq] 异步投递成功 topic={}, msgId={}", topic, msgId);
            }

            @Override
            public void onFailure(Throwable ex) {
                log.error("[SendToMq] 异步投递 Kafka 失败，触发 MySQL 队列兜底降级 topic={}, msgId={}", topic, msgId, ex);
                try {
                    SendToMysql(sendMsgReq);
                } catch (Exception fallbackEx) {
                    log.error("[SendToMq] Kafka 失败兜底写 MySQL 仍异常 msgId={}", msgId, fallbackEx);
                }
            }
        });
        return msgId;
    }

    @Override
    public String SendToTimer(SendMsgReq sendMsgReq) {
        if (StringUtils.isBlank(sendMsgReq.getMsgID())) {
            sendMsgReq.setMsgID(snowflakeIdGenerator.nextIdStr());
        }
        String msgId = sendMsgReq.getMsgID();
        long sendTimestampMs = TimerMsgCache.normalizeToEpochMillis(sendMsgReq.getSendTimestamp());
        sendMsgReq.setSendTimestamp(sendTimestampMs);

        String mqData = JSONUtil.toJsonString(sendMsgReq);

        MsgQueueTimerModel newMsgModel = new MsgQueueTimerModel();
        newMsgModel.setMsgId(msgId);
        newMsgModel.setReq(mqData);
        newMsgModel.setSendTimestamp(sendTimestampMs);
        newMsgModel.setStatus(MsgStatus.Pending.getStatus());

        // 1. 先持久化到 MySQL（支持同一 msgId 多次退避重试幂等 upsert 更新触发时间）
        msgQueueTimerMapper.upsert(newMsgModel);

        // 2. 再写入 Redis ZSet 秒级稀疏时间桶索引
        timerMsgCache.cacheSaveMsgTimePoint(sendTimestampMs);

        log.debug("[SendToTimer] 定时/退避任务已登记 msgId={}, triggerAtMs={}", msgId, sendTimestampMs);
        return msgId;
    }

    @Override
    public void SendToDlq(DeadLetterMsgDTO deadLetterMsg) {
        String payload = JSONUtil.toJsonString(deadLetterMsg);
        try {
            kafkaTemplate.send(Constants.TOPIC_DLQ, deadLetterMsg.getMsgId(), payload)
                    .get(KAFKA_SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            log.warn("[SendToDlq] 消息已转入死信队列 topic={}, msgId={}, retryCount={}, reason={}",
                    Constants.TOPIC_DLQ, deadLetterMsg.getMsgId(), deadLetterMsg.getRetryCount(), deadLetterMsg.getErrorReason());
        } catch (Exception e) {
            log.error("[SendToDlq] 投递死信队列异常 msgId={}", deadLetterMsg.getMsgId(), e);
            throw new BusinessException(ErrorCode.DEAD_LETTER_ERROR, "投递死信队列失败: " + e.getMessage());
        }
    }
}
