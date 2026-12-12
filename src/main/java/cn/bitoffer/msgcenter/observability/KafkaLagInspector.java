package cn.bitoffer.msgcenter.observability;

import cn.bitoffer.msgcenter.constant.Constants;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.stereotype.Component;

import javax.annotation.PreDestroy;
import java.util.*;
import java.util.concurrent.TimeUnit;

/**
 * Kafka 四大消费组实时积压 (Lag) 与高优端到端耗时查询组件
 */
@Component
@Slf4j
public class KafkaLagInspector {

    private static final List<String> MONITORED_GROUPS = Arrays.asList(
            Constants.GROUP_HIGH,
            Constants.GROUP_MIDDLE,
            Constants.GROUP_LOW,
            Constants.GROUP_RETRY
    );

    @Autowired(required = false)
    private KafkaProperties kafkaProperties;

    @Autowired(required = false)
    private MsgMetricsCollector metricsCollector;

    private volatile AdminClient cachedAdminClient;

    public Map<String, Object> inspectKafkaLag() {
        Map<String, Object> result = new LinkedHashMap<>();
        Map<String, Long> groupLags = new LinkedHashMap<>();
        for (String group : MONITORED_GROUPS) {
            groupLags.put(group, 0L);
        }

        AdminClient client = getOrCreateAdminClient();
        if (client == null) {
            result.put("available", false);
            result.put("groupLags", groupLags);
            result.put("highTopicLag", 0L);
            result.put("highE2eAvgLatencyMs", metricsCollector != null ? metricsCollector.getWindowHighE2eAvgLatencyMs(60) : 0L);
            return result;
        }

        boolean available = true;
        try {
            for (String group : MONITORED_GROUPS) {
                Map<TopicPartition, OffsetAndMetadata> committed = client
                        .listConsumerGroupOffsets(group)
                        .partitionsToOffsetAndMetadata()
                        .get(3, TimeUnit.SECONDS);
                if (committed == null || committed.isEmpty()) {
                    groupLags.put(group, 0L);
                    continue;
                }
                Map<TopicPartition, OffsetSpec> offsetSpecMap = new HashMap<>();
                for (TopicPartition tp : committed.keySet()) {
                    offsetSpecMap.put(tp, OffsetSpec.latest());
                }
                Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> endOffsets =
                        client.listOffsets(offsetSpecMap).all().get(3, TimeUnit.SECONDS);
                long totalLag = 0L;
                for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : committed.entrySet()) {
                    TopicPartition tp = entry.getKey();
                    long committedOffset = entry.getValue() != null ? entry.getValue().offset() : 0L;
                    ListOffsetsResult.ListOffsetsResultInfo endInfo = endOffsets.get(tp);
                    long endOffset = endInfo != null ? endInfo.offset() : committedOffset;
                    totalLag += Math.max(0L, endOffset - committedOffset);
                }
                groupLags.put(group, totalLag);
            }
        } catch (Exception e) {
            available = false;
            log.warn("[KafkaLagInspector] 查询 Kafka Consumer Group Lag 失败: {}", e.getMessage());
            result.put("error", e.getMessage());
        }

        result.put("available", available);
        result.put("groupLags", groupLags);
        result.put("highTopicLag", groupLags.getOrDefault(Constants.GROUP_HIGH, 0L));
        result.put("middleTopicLag", groupLags.getOrDefault(Constants.GROUP_MIDDLE, 0L));
        result.put("lowTopicLag", groupLags.getOrDefault(Constants.GROUP_LOW, 0L));
        result.put("retryTopicLag", groupLags.getOrDefault(Constants.GROUP_RETRY, 0L));
        result.put("highE2eAvgLatencyMs", metricsCollector != null ? metricsCollector.getWindowHighE2eAvgLatencyMs(60) : 0L);
        return result;
    }

    private AdminClient getOrCreateAdminClient() {
        if (cachedAdminClient != null) {
            return cachedAdminClient;
        }
        if (kafkaProperties == null || kafkaProperties.getBootstrapServers() == null
                || kafkaProperties.getBootstrapServers().isEmpty()) {
            return null;
        }
        synchronized (this) {
            if (cachedAdminClient == null) {
                Map<String, Object> props = new HashMap<>();
                props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                        String.join(",", kafkaProperties.getBootstrapServers()));
                props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 3000);
                props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 3500);
                cachedAdminClient = AdminClient.create(props);
            }
        }
        return cachedAdminClient;
    }

    @PreDestroy
    public void close() {
        if (cachedAdminClient != null) {
            try {
                cachedAdminClient.close();
            } catch (Exception ignored) {
            }
        }
    }
}
