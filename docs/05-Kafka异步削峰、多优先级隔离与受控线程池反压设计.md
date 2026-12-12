# 05. Kafka 异步削峰、多优先级隔离与受控线程池反压设计

## 1. 有什么问题？（原异步消费链路的核心隐患）

在改造前的 `SendMsgServiceImpl`、`KafkaConfig`、`KafkaMsgConsumer` 与 `MsgCenterAsyncPool` 中，存在五处高并发生产环境必然踩雷的设计缺陷：

1. **生产端“先发 MQ 后落库”竞态 Bug**：
   - 原 `SendMsgServiceImpl` 先执行 `sendMsgManager.SendToMq(sendMsgReq)`，随后才调用 `msgRecordService.CreateMsgRecord(...)`。在 Kafka 毫秒级消费速度下，消费者经常**比主线程落库更早收到消息**，查询 `t_msg_record` 返回 `null`，一旦触发重试直接报 `NullPointerException` 并在 `finally` 块里误 `ack`，消息永久丢失！
2. **伪优先级隔离（共用同一 Consumer Group）**：
   - 原 `KafkaMsgConsumer` 虽然拆了 `high-topic`、`middle-topic`、`low-topic`、`retry-topic`，但四个 `@KafkaListener` 却**全部共用同一个 `groupId = "TEST_GROUP"`**！
   - **隐患**：Kafka Rebalance 是以 Consumer Group 为单位触发的。一旦 `low-topic` 消费组扩容、重启或某条营销消息超时，会引发整个 `TEST_GROUP` 停顿重平衡，连累 `high-topic` 验证码消费一起暂停！
3. **单条同步消费吞吐极低，而盲目异步又会导致丢消息**：
   - 三方网关调用（SMTP 握手、短信 HTTPS）单次 RTT 往往在 100ms~1000ms。原代码在 Kafka Listener 线程中逐条同步消费，单线程每秒只能发 2~10 条消息；
   - 如果为了提速直接加个 `@Async` 把任务丢进线程池然后立刻 `ack.acknowledge()`，一旦进程重启或 OOM，**内存队列里尚未发出的几千条已 ACK 消息将永久蒸发**！
4. **无界队列导致 OOM 崩盘风险**：
   - 若消费端使用默认无界队列线程池，当三方短信网关响应从 50ms 恶化到 2000ms 时，Kafka 消费者仍源源不断从 Broker 拉取消息塞进内存队列，几分钟内就会撑爆 JVM 堆内存触发 Full GC 乃至 OOM。
5. **反压超时引发 Rebalance 死循环的隐藏陷阱**：
   - 使用有界队列 + `CallerRunsPolicy` 反压时，如果 `max.poll.records` 设得过大（例如默认 500 条）或三方调用没设超时，Kafka Listener 线程被阻塞超过 `max.poll.interval.ms`（默认 5 分钟），Broker 会判定消费者假死并将其踢出消费组，导致反复 Rebalance 和重复消费！

---

## 2. 针对此采用了什么方法？（端到端削峰隔离与反压架构）

```mermaid
flowchart LR
    Prod["SendMsgServiceImpl<br/>1. 先落库 PENDING<br/>2. 按优先级同步确认发 Kafka"] --> HighT["high-topic<br/>(xmsg-high-group)"]
    Prod --> MidT["middle-topic<br/>(xmsg-middle-group)"]
    Prod --> LowT["low-topic<br/>(xmsg-low-group)"]
    Timer["退避到期"] --> RetryT["retry-topic<br/>(xmsg-retry-group)"]

    HighT -->|"批量拉取 <=50条"| HighPool["highMsgConsumeExecutor<br/>core=16, max=32, ArrayBlockingQueue(256)<br/>CallerRunsPolicy"]
    MidT -->|"批量拉取 <=50条"| MidPool["middleMsgConsumeExecutor<br/>core=8, max=16, ArrayBlockingQueue(256)<br/>CallerRunsPolicy"]
    LowT -->|"批量拉取 <=50条"| LowPool["lowMsgConsumeExecutor<br/>core=4, max=8, ArrayBlockingQueue(128)<br/>CallerRunsPolicy"]
    RetryT -->|"批量拉取 <=50条"| RetryPool["retryMsgConsumeExecutor<br/>core=4, max=8, ArrayBlockingQueue(128)<br/>CallerRunsPolicy"]

    HighPool & MidPool & LowPool & RetryPool --> Barrier["CompletableFuture.allOf() 批次屏障<br/>等待本批全部处理完毕(成功/幂等/转入退避或DLQ)"]
    Barrier --> ManualAck["ack.acknowledge() 手动立即提交 Offset"]
```

### 四项核心协同设计
1. **生产端写前落库与同步确认**：先持久化 `t_msg_record(PENDING)`，再以 `msgId` 为 Key 发送至对应优先级 Topic 并等待 Broker 确认，根治消费先于落库竞态。
2. **全链路三级物理隔离（Topic + 独立 Group + 独立线程池）**：
   - `high-topic` -> `xmsg-high-group` -> `highMsgConsumeExecutor`（高并发配额保障验证码毫秒送达）；
   - `middle-topic` -> `xmsg-middle-group` -> `middleMsgConsumeExecutor`；
   - `low-topic` -> `xmsg-low-group` -> `lowMsgConsumeExecutor`（即使 100 万条营销消息积压，也不占用验证码一分一毫的消费线程或引发其 Rebalance）；
   - `retry-topic` -> `xmsg-retry-group` -> `retryMsgConsumeExecutor`。
3. **批量拉取 + IO 并行线程池 + 批次屏障手动提交 Offset**：
   - 关闭自动提交（`enable.auto.commit=false`），开启 `batchListener=true` 与 `AckMode.MANUAL_IMMEDIATE`；
   - 将单次 `poll` 拉到的批次（上限 50 条）并发提交给对应优先级的 `ThreadPoolExecutor`，主拉取线程通过 `CompletableFuture.allOf(futures).join()` 阻塞等待本批全部落地后再调用 `ack.acknowledge()`，实现**既并行高吞吐，又严格不丢消息**！
4. **有界 `ArrayBlockingQueue` + `CallerRunsPolicy` 自然反压 + 防 Rebalance 约束**：
   - 队列满载时，`CallerRunsPolicy` 让 Kafka Listener 线程亲自执行推送，自然放慢拉取节奏，内存占用严格有界绝不 OOM；
   - 同时将 `max.poll.records` 约束为 `50`，为三方网关配置强制超时（`5s`）与 Sentinel 慢调用熔断，确保单批最坏耗时远低于 `max.poll.interval.ms (300s)`，彻底消除反压触发 Rebalance 的隐患。

---

## 3. 具体的核心代码如何实现？

### 3.1 手动配置 IO 密集型有界线程池（`MsgCenterAsyncPool`）
核心代码位于 `cn.bitoffer.msgcenter.common.pool.MsgCenterAsyncPool`：

```java
@Bean(name = "highMsgConsumeExecutor", destroyMethod = "shutdown")
public ThreadPoolExecutor highMsgConsumeExecutor() {
    return createBoundedIoExecutor("kafka-high-push-", 16, 32, 256);
}

public static ThreadPoolExecutor createBoundedIoExecutor(String threadPrefix,
                                                         int corePoolSize,
                                                         int maxPoolSize,
                                                         int queueCapacity) {
    return new ThreadPoolExecutor(
            corePoolSize,
            maxPoolSize,
            60L,
            TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(queueCapacity),  // 有界队列严格控制堆内存上限防 OOM
            new NamedThreadFactory(threadPrefix),     // 清晰线程命名方便 Arthas/jstack 排障
            new ThreadPoolExecutor.CallerRunsPolicy() // 队列满时回退给 Kafka 拉取线程执行，自动反压降速
    );
}
```

### 3.2 Kafka 批量手动提交容器工厂（`KafkaConfig`）
核心代码位于 `cn.bitoffer.msgcenter.consumer.config.KafkaConfig`：

```java
@Bean
public ConsumerFactory<String, String> kafkaManualConsumerFactory() {
    Map<String, Object> props = properties.buildConsumerProperties();
    props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
    props.putIfAbsent(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 50);
    return new DefaultKafkaConsumerFactory<>(props);
}

@Bean(name = "kafkaBatchManualAckListenerContainerFactory")
public KafkaListenerContainerFactory<ConcurrentMessageListenerContainer<String, String>> kafkaBatchManualAckListenerContainerFactory() {
    ConcurrentKafkaListenerContainerFactory<String, String> factory = new ConcurrentKafkaListenerContainerFactory<>();
    factory.setConsumerFactory(kafkaManualConsumerFactory());
    factory.setBatchListener(true);
    factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
    return factory;
}
```

### 3.3 独立消费者组批量并行消费与屏障提交（`KafkaMsgConsumer`）
核心代码位于 `cn.bitoffer.msgcenter.consumer.KafkaMsgConsumer`：

```java
@KafkaListener(
        topics = Constants.TOPIC_HIGH,
        groupId = Constants.GROUP_HIGH,
        concurrency = "3",
        containerFactory = "kafkaBatchManualAckListenerContainerFactory"
)
public void consumeHighBatch(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
    handleBatch(records, ack, Constants.TOPIC_HIGH, highMsgConsumeExecutor);
}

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
        // 队列满载时 CallerRunsPolicy 会让当前 Kafka Listener 线程同步执行，实现天然反压降速
        futures[i] = CompletableFuture.runAsync(() -> processSingleRecord(record, topic), executor);
    }

    // 关键屏障：等待本批所有消息全部处理完（成功/幂等跳过/转储退避或DLQ）后再提交 Offset
    CompletableFuture.allOf(futures).join();
    ack.acknowledge();
}
```

---

## 4. 还有其他方法吗？（并发与隔离候选方案横向对比）

### 4.1 优先级隔离方案对比

| 方案 | 原理 | 优点 | 缺点 |
| :--- | :--- | :--- | :--- |
| **单 Topic + 内存优先级队列（`PriorityBlockingQueue`）** | 消费进内存再按优先级排序 | Topic 数量少 | 若低优消息把 Partition 填满，高优消息仍被堵在 Broker 磁盘尾部无法被拉出，根本治不了队头阻塞 |
| **多 Topic + 共用同一 Consumer Group** | 原项目做法 | 配置略省事 | 共享 Rebalance 域，低优抖动拖垮高优消费 |
| **按优先级拆 Topic + 独立 Consumer Group + 独立线程池（本方案）** | 端到端全链路舱壁隔离 | **彻底物理隔离积压、Rebalance 与线程资源，高优验证码 SLA 绝对可控** | 需维护 4~5 个 Topic（对消息中台而言完全值得） |

### 4.2 线程池拒绝策略对比

| 拒绝策略 | 下游变慢/突发洪峰时的行为 | 适用性分析 |
| :--- | :--- | :--- |
| **`AbortPolicy`（默认）** | 直接抛 `RejectedExecutionException` | 导致大量正常消费任务报错进入重试或丢失，雪上加霜 |
| **`DiscardPolicy` / `DiscardOldestPolicy`** | 静默丢弃任务 | **绝对禁止**：消息系统严禁静默丢消息 |
| **无界 `LinkedBlockingQueue`** | 无限堆积任务直到堆内存耗尽 | **绝对禁止**：必然引发 Full GC 与 OOM 宕机 |
| **有界 `ArrayBlockingQueue` + `CallerRunsPolicy`（本方案）** | 满载时交由提交线程（Kafka 拉取线程）同步执行 | **零丢消息、内存严格有界、自动放慢 Kafka `poll()` 节奏形成端到端反压** |

---

## 5. 为什么采用这个方法？（Trade-off 权衡）

1. **为什么不用单纯增大 `concurrency`（Kafka 分区消费线程数）代替业务线程池？**
   - Kafka 消费并发度严格受限于 Topic 的 Partition 数量（例如 `high-topic` 只有 6 个分区，开 32 个 Listener 线程会有 26 个空转）。通过“少量 Listener 批量拉取 + IO 密集型业务 `ThreadPoolExecutor` 并行下发”，即使只有 3~6 个分区，单实例也能轻松拉起 32 个并发线程并行等待三方网关 IO，吞吐提升 **5~10 倍**！
2. **线程池核心参数如何估算（IO 密集型公式）？**
   - 遵循经典并发估算模型：$N_{\text{threads}} = N_{\text{cpu}} \times U_{\text{cpu}} \times (1 + \frac{W}{C})$。在三方推送场景中，网络等待时间 $W$（~200ms）远大于 CPU 模板渲染时间 $C$（~2ms），但同时受限于下游网关连接数和反压边界，因此对高优通道配置 `16~32` 线程、中低优梯度收缩至 `8~16` 和 `4~8` 线程，配合 `128~256` 有界队列，在吞吐与内存安全间取得最佳平衡。
3. **如何平衡“批量屏障等待”与“长尾慢请求”？**
   - 批量 `allOf().join()` 的唯一潜在短板是“木桶效应”——整批 Offset 提交速度取决于本批最慢的那条消息。我们通过两层保险彻底收敛木桶上限：① `EmailServiceImpl` 等通道强制设置 5s 读写超时；② Sentinel 慢调用比例熔断在三方变慢时立刻秒级快速失败转入退避重试，绝不拖慢整批提交！

---

## 6. 达到了什么效果 & 个人系统设计思想沉淀

- **实际效果**：
  - 单元测试 `KafkaBackpressureIdempotentSentinelTest.testBatchParallelConsumeCallerRunsBackpressureAndManualAckAfterAllDone` 精准实证：当有界队列满载时，任务自动回退至 Kafka 调用线程同步执行（反压生效），且 `ack.acknowledge()` 严格在本批所有任务 100% 完成后才触发！
  - 高优验证码通道与低优营销通道实现了完全的 Topic、Group 与线程池物理隔离。
- **设计思想沉淀**：**“系统稳定性不取决于你能吞下多少流量，而取决于下游变慢时你能否优雅地把压力传回给队列”**——通过 `Kafka 磁盘缓冲 + 有界线程池 + CallerRunsPolicy + 超时熔断`，我们构建了一条具备自我调节呼吸能力的弹性数据管道。
