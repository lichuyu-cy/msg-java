package cn.bitoffer.msgcenter.consumer;

import cn.bitoffer.msgcenter.constant.Constants;
import cn.bitoffer.msgcenter.mapper.DeadLetterMapper;
import cn.bitoffer.msgcenter.model.DeadLetterModel;
import cn.bitoffer.msgcenter.model.dto.DeadLetterMsgDTO;
import cn.bitoffer.msgcenter.observability.MsgMetricsCollector;
import cn.bitoffer.msgcenter.observability.RealAlertService;
import cn.bitoffer.msgcenter.utils.JSONUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * DLQ 死信队列独立消费者：
 * 持久化死信消息到 t_msg_dead_letter 表并输出高优告警日志，支持后续人工排查与接口重放补偿
 */
@Component
@Slf4j
public class DlqMsgConsumer {

    @Autowired
    private DeadLetterMapper deadLetterMapper;

    @Autowired(required = false)
    private MsgMetricsCollector metricsCollector;

    @Autowired(required = false)
    private RealAlertService alertService;

    @KafkaListener(
            topics = Constants.TOPIC_DLQ,
            groupId = Constants.GROUP_DLQ,
            concurrency = "1",
            containerFactory = "kafkaManualAckListenerContainerFactory"
    )
    public void consumeDlq(ConsumerRecord<String, String> record, Acknowledgment ack) {
        String payload = record.value();
        try {
            if (StringUtils.isBlank(payload)) {
                return;
            }
            DeadLetterMsgDTO dto = JSONUtil.parseObject(payload, DeadLetterMsgDTO.class);
            if (dto == null || StringUtils.isBlank(dto.getMsgId())) {
                log.error("[DLQ] 死信载荷反序列化异常: {}", payload);
                return;
            }

            DeadLetterModel model = new DeadLetterModel();
            model.setMsgId(dto.getMsgId());
            model.setSourceId(StringUtils.defaultString(dto.getSourceId(), "UNKNOWN"));
            model.setChannel(dto.getChannel());
            model.setPriority(dto.getOriginalPriority());
            model.setReqJson(JSONUtil.toJsonString(dto.getSendMsgReq()));
            model.setRetryCount(dto.getRetryCount());
            model.setErrorCode(dto.getErrorCode());
            model.setErrorReason(dto.getErrorReason());
            model.setStatus(0); // 待人工处理

            deadLetterMapper.upsert(model);
            if (metricsCollector != null) {
                metricsCollector.recordDlq(model.getChannel());
            }
            if (alertService != null) {
                alertService.alertDeadLetter(model.getMsgId(), model.getSourceId(),
                        model.getChannel(), model.getRetryCount(), model.getErrorReason());
            }
            log.error("[DLQ-ALERT] 死信消息已归档落库，请人工介入排查! msgId={}, sourceId={}, channel={}, retryCount={}, reason={}",
                    model.getMsgId(), model.getSourceId(), model.getChannel(), model.getRetryCount(), model.getErrorReason());
        } catch (Exception e) {
            log.error("[DLQ] 死信归档落库异常 payload={}", payload, e);
        } finally {
            ack.acknowledge();
        }
    }
}
