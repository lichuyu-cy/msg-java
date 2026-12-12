package cn.bitoffer.msgcenter.consumer;

import cn.bitoffer.msgcenter.constant.Constants;
import cn.bitoffer.msgcenter.manager.DealMsgManager;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import cn.bitoffer.msgcenter.observability.MsgMetricsCollector;
import cn.bitoffer.msgcenter.observability.TraceIdContext;
import cn.bitoffer.msgcenter.retry.RetryAndDlqCoordinator;
import cn.bitoffer.msgcenter.utils.JSONUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadPoolExecutor;

/**
 * Kafka 优先级隔离批量消费者：
 * 1. 按高/中/低/重试拆分独立 Topic 与独立 Consumer Group，彻底隔离 Rebalance 与消费积压
 * 2. 启用批量拉取（List<ConsumerRecord>），分发至各自隔离的 IO 密集型有界 ThreadPoolExecutor 并行执行
 * 3. 当三方网关变慢或流量突发导致队列满载时，CallerRunsPolicy 在 Kafka Listener 线程同步执行形成天然反压降速防 OOM
 * 4. 通过 CompletableFuture.allOf 等待整批任务全部安全落地（成功/幂等跳过/转入退避重试或 DLQ）后再手动提交 Offset，保证消息不丢
 */
@Component
@Slf4j
public class KafkaMsgConsumer {

    @Autowired
    private DealMsgManager dealMsgManager;

    @Autowired
    private RetryAndDlqCoordinator retryAndDlqCoordinator;

    @Autowired(required = false)
    private MsgMetricsCollector metricsCollector;

    @Autowired
    @Qualifier("highMsgConsumeExecutor")
    private ThreadPoolExecutor highMsgConsumeExecutor;

    @Autowired
    @Qualifier("middleMsgConsumeExecutor")
    private ThreadPoolExecutor middleMsgConsumeExecutor;

    @Autowired
    @Qualifier("lowMsgConsumeExecutor")
    private ThreadPoolExecutor lowMsgConsumeExecutor;

    @Autowired
    @Qualifier("retryMsgConsumeExecutor")
    private ThreadPoolExecutor retryMsgConsumeExecutor;

    @KafkaListener(
            topics = Constants.TOPIC_HIGH,
            groupId = Constants.GROUP_HIGH,
            concurrency = "3",
            containerFactory = "kafkaBatchManualAckListenerContainerFactory"
    )
    public void consumeHighBatch(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
        handleBatch(records, ack, Constants.TOPIC_HIGH, highMsgConsumeExecutor);
    }

    @KafkaListener(
            topics = Constants.TOPIC_MIDDLE,
            groupId = Constants.GROUP_MIDDLE,
            concurrency = "2",
            containerFactory = "kafkaBatchManualAckListenerContainerFactory"
    )
    public void consumeMiddleBatch(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
        handleBatch(records, ack, Constants.TOPIC_MIDDLE, middleMsgConsumeExecutor);
    }

    @KafkaListener(
            topics = Constants.TOPIC_LOW,
            groupId = Constants.GROUP_LOW,
            concurrency = "1",
            containerFactory = "kafkaBatchManualAckListenerContainerFactory"
    )
    public void consumeLowBatch(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
        handleBatch(records, ack, Constants.TOPIC_LOW, lowMsgConsumeExecutor);
    }

    @KafkaListener(
            topics = Constants.TOPIC_RETRY,
            groupId = Constants.GROUP_RETRY,
            concurrency = "1",
            containerFactory = "kafkaBatchManualAckListenerContainerFactory"
    )
    public void consumeRetryBatch(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
        handleBatch(records, ack, Constants.TOPIC_RETRY, retryMsgConsumeExecutor);
    }

    /**
     * 批量并行消费 + 批次完成屏障 + 手动提交 Offset
     */
    void handleBatch(List<ConsumerRecord<String, String>> records,
                     Acknowledgment ack,
                     String topic,
                     ThreadPoolExecutor executor) {
        if (records == null || records.isEmpty()) {
            ack.acknowledge();
            return;
        }

        CompletableFuture<?>[] futures = new CompletableFuture<?>[records.size()];
        for (int i = 0; i < records.size(); i++) {
            ConsumerRecord<String, String> record = records.get(i);
            // 当线程池 + 有界队列满载时，CallerRunsPolicy 会让当前 Kafka Listener 线程亲自执行任务，自动放慢消费拉取节奏
            futures[i] = CompletableFuture.runAsync(() -> processSingleRecord(record, topic), executor);
        }

        // 等待本批所有消息全部处理完成（成功、幂等跳过、或已安全转储至退避重试/DLQ）后，再手动提交 Offset
        CompletableFuture.allOf(futures).join();
        ack.acknowledge();
        log.debug("[KafkaBatch] 批次消费与手动 ACK 完成 topic={}, batchSize={}", topic, records.size());
    }

    void processSingleRecord(ConsumerRecord<String, String> record, String topic) {
        String payload = record.value();
        if (StringUtils.isBlank(payload)) {
            return;
        }
        SendMsgReq parsed = JSONUtil.parseObject(payload, SendMsgReq.class);
        String traceId = parsed != null ? parsed.getTraceId() : null;
        TraceIdContext.runWithTraceId(traceId, () -> {
            try {
                dealMsgManager.DealOneMsg(parsed);
                if (Constants.TOPIC_HIGH.equals(topic) && metricsCollector != null && record.timestamp() > 0) {
                    long e2eMs = Math.max(0L, System.currentTimeMillis() - record.timestamp());
                    metricsCollector.recordHighE2eLatency(e2eMs);
                }
                log.debug("[KafkaConsume] 消息消费处理完成 topic={}, partition={}, offset={}, msgId={}",
                        topic, record.partition(), record.offset(), parsed != null ? parsed.getMsgID() : "null");
            } catch (Exception ex) {
                log.error("[KafkaConsume] 消息消费失败，转入退避重试/死信决策 topic={}, msgId={}",
                        topic, parsed != null ? parsed.getMsgID() : "null", ex);
                if (parsed != null) {
                    try {
                        retryAndDlqCoordinator.handleConsumeFailure(parsed, ex);
                    } catch (Exception coordEx) {
                        log.error("[KafkaConsume] 退避重试/死信转储自身发生异常 msgId={}", parsed.getMsgID(), coordEx);
                    }
                }
            }
        });
    }
}
