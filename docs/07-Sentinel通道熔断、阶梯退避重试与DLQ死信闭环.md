# 07. Sentinel 通道熔断、阶梯退避重试与 DLQ 死信闭环

## 1. 有什么问题？（外部三方网关故障下的雪崩与死循环）

在通用消息推送系统中，**短信运营商网关、SMTP 邮件服务器、飞书 API 是完全不可控的外部黑盒**。改造前的工程面对外部通道故障时存在三个灾难性弱点：

1. **无熔断与出口流控，慢通道拖死整个服务**：
   - 原 `pom.xml` 未引入 Sentinel，且 `EmailServiceImpl` 甚至没有配置 SMTP 连接/读写超时。
   - 一旦某家短信网关或 QQ SMTP 服务器发生抖动（RT 飙升到 10 秒或持续返回 502），所有消费线程都会死等在慢 IO 上，迅速打满线程池并触发反压雪崩，最终导致整个消息中心不可用。
2. **0 延迟热循环重试风暴**：
   - 原 `KafkaMsgConsumer.handleMqRetryAfterFailure()` 在发送失败后**不做任何延迟**，立刻把消息原封不动打回 `retry-topic`！
   - 5 次重试往往在 **200 毫秒内**全部消耗完毕！这既完全没有给抖动的三方网关留出恢复窗口（白白把可恢复的瞬时故障打成永久失败），又在下游本来就快崩溃时放大了 5 倍并发流量，形成典型的**重试风暴（Retry Storm）**。
3. **超限后静默丢弃，缺乏 DLQ 死信闭环**：
   - 原代码在 `retryCount >= maxRetryCount` 时仅把 `t_msg_record.status` 改为 `Failed` 就结束了，没有独立的死信队列（DLQ）做故障隔离归档，没有告警入口，也不支持三方通道恢复后的一键人工重放补偿。

---

## 2. 针对此采用了什么方法？（熔断 + 阶梯退避 + 死信补偿闭环）

我们构建了三层递进的外部故障容错闭环：**Sentinel 快速熔断 -> 架构复用阶梯退避重试 -> DLQ 死信持久化与重放补偿**：

```mermaid
flowchart TD
    Exec["DealMsgManager 调用三方推送"] --> Sentinel{"Sentinel 通道保护<br/>(XMSG_PUSH_CHANNEL_EMAIL/SMS/LARK)<br/>1. 慢调用比例熔断 (RT>1500ms, 比例>50%)<br/>2. 异常比例熔断 (比例>40%)<br/>3. 出口 QPS 流控"}
    Sentinel -->|"放行且成功"| OK["状态机置 SUCCEED(3) + 写终态幂等"]
    Sentinel -->|"触发 BlockException 熔断/流控<br/>或三方异常 (Tracer.trace 记入窗口)"| Coord["RetryAndDlqCoordinator 决策器"]

    Coord --> Fatal{"是否不可恢复业务异常?<br/>(如模板已被删除)"}
    Fatal -->|"是"| ToDLQ["直接转入 DLQ (跳过无意义重试)"]
    Fatal -->|"否"| CheckCnt{"retryCount < maxRetryCount (默认5)?"}

    CheckCnt -->|"是"| Backoff["计算阶梯退避延迟<br/>5s -> 15s -> 30s -> 60s -> 120s<br/>状态置 RETRYING(5)"]
    Backoff --> ReuseTimer["复用 MySQL + Redis ZSet 定时引擎<br/>(零线程阻塞、持久化防重启丢重试)"]
    ReuseTimer -->|"退避到期"| RetryTopic["投递独立 Kafka retry-topic<br/>(xmsg-retry-group 消费重试)"]
    RetryTopic --> Exec

    CheckCnt -->|"否 (重试耗尽)"| ToDLQ
    ToDLQ --> DlqTopic["投递 Kafka dlq-topic (xmsg-dlq-group)"]
    DlqTopic --> DlqTable["DlqMsgConsumer 落库 t_msg_dead_letter + 高优告警"]
    DlqTable -->|"三方恢复后运维触发"| Replay["POST /msg/dlq/replay<br/>CAS 抢占 + 清理幂等态 + 重投 retry-topic"]
```

---

## 3. 具体的核心代码如何实现？

### 3.1 Sentinel 按渠道配置慢调用比例、异常比例熔断与流控（`SentinelRuleConfig`）
核心代码位于 `cn.bitoffer.msgcenter.sentinel.SentinelRuleConfig`：

```java
for (ChannelEnum channel : ChannelEnum.values()) {
    String resource = Constants.SENTINEL_RESOURCE_CHANNEL_PREFIX + channel.getCode();

    // 1. 慢调用比例熔断：单次 RT > 1500ms 计为慢调用；10s 窗口内请求>=5且慢调用占比>=50% -> 熔断 15s
    DegradeRule slowRule = new DegradeRule(resource);
    slowRule.setGrade(RuleConstant.DEGRADE_GRADE_RT);
    slowRule.setCount(slowRtMs);
    slowRule.setSlowRatioThreshold(slowRatioThreshold);
    slowRule.setMinRequestAmount(minRequestAmount);
    slowRule.setStatIntervalMs(statIntervalMs);
    slowRule.setTimeWindow(timeWindowSec);
    degradeRules.add(slowRule);

    // 2. 异常比例熔断：10s 窗口内请求>=5且异常占比>=40% -> 熔断 15s（过后进入 HALF-OPEN 半开探测）
    DegradeRule exRule = new DegradeRule(resource);
    exRule.setGrade(RuleConstant.DEGRADE_GRADE_EXCEPTION_RATIO);
    exRule.setCount(exceptionRatioThreshold);
    exRule.setMinRequestAmount(minRequestAmount);
    exRule.setStatIntervalMs(statIntervalMs);
    exRule.setTimeWindow(timeWindowSec);
    degradeRules.add(exRule);

    // 3. 通道出口 QPS 保护：防止积压恢复瞬间打爆运营商连接限制
    FlowRule flowRule = new FlowRule(resource);
    flowRule.setGrade(RuleConstant.FLOW_GRADE_QPS);
    flowRule.setCount(qpsLimit);
    flowRules.add(flowRule);
}
DegradeRuleManager.loadRules(degradeRules);
FlowRuleManager.loadRules(flowRules);
```

### 3.2 `SphU.entry` + `Tracer.trace(ex)` 埋点执行器（`ChannelSentinelExecutor`）
> **实战关键坑点**：在编程式使用 `SphU.entry(resource)` 时，Sentinel 默认**不会**自动统计业务抛出的异常！必须在 `catch (Throwable ex)` 中显式调用 **`Tracer.trace(ex)`**，否则 `DEGRADE_GRADE_EXCEPTION_RATIO` 异常比例熔断器永远不会打开！

```java
public void executeWithSentinel(ChannelEnum channelEnum, MsgPushService pushService, ChannelMsgBase msgBase) {
    String resource = SentinelRuleConfig.buildResourceName(channelEnum);
    Entry entry = null;
    try {
        entry = SphU.entry(resource);
        pushService.pushMsg(msgBase);
    } catch (BlockException blockEx) {
        // 触发熔断(DegradeException)或出口限流(FlowException)，快速失败转入退避重试
        throw new ChannelCircuitBreakException(resource, blockEx);
    } catch (Throwable ex) {
        // 务必调用 Tracer.trace(ex) 喂给 Sentinel 滑动窗口统计异常比例
        Tracer.trace(ex);
        if (ex instanceof RuntimeException) {
            throw (RuntimeException) ex;
        }
        throw new BusinessException(ErrorCode.PUSH_MSG_ERROR, "三方通道推送异常: " + ex.getMessage());
    } finally {
        if (entry != null) {
            entry.exit();
        }
    }
}
```

### 3.3 阶梯退避重试与死信升级协调器（`RetryAndDlqCoordinator`）
核心代码位于 `cn.bitoffer.msgcenter.retry.RetryAndDlqCoordinator`：

```java
public void handleConsumeFailure(SendMsgReq req, Throwable cause) {
    String msgId = req.getMsgID();
    MsgRecordModel record = msgRecordMapper.getMsgById(msgId);
    int currentRetryCount = record == null ? 0 : record.getRetryCount();

    // 1. 不可恢复业务异常（如模板被删），不浪费重试次数直接进 DLQ
    if (cause instanceof NonRetryableMsgException) {
        moveToDeadLetter(req, record, currentRetryCount, cause);
        return;
    }

    // 2. 重试次数达到上限，状态机收敛为 FAILED 并投递 Kafka dlq-topic
    int maxRetry = sendMsgConf.getMaxRetryCount();
    if (currentRetryCount >= maxRetry) {
        moveToDeadLetter(req, record, currentRetryCount, cause);
        return;
    }

    // 3. 阶梯退避（5s -> 15s -> 30s -> 60s -> 120s），更新状态机 RETRYING 并复用定时引擎延迟触发
    int nextRetryCount = currentRetryCount + 1;
    long delaySec = sendMsgConf.getBackoffDelaySeconds(nextRetryCount);
    long nextTriggerMs = System.currentTimeMillis() + delaySec * 1000L;

    msgRecordService.updateRetryCountAndStatus(msgId, nextRetryCount, MsgStatus.Retrying);

    SendMsgReq retryReq = copyForRetry(req, nextTriggerMs); // priority 设为 PRIORITY_RETRY
    sendMsgManager.SendToTimer(retryReq); // 持久化 t_msg_tmp_queue_timer(upsert) + 写入 ZSet 秒桶
}
```

### 3.4 DLQ 死信消费归档与人工重放补偿（`DlqMsgConsumer` & `DeadLetterServiceImpl`）
- `DlqMsgConsumer` 监听独立 `dlq-topic`（`xmsg-dlq-group`），将包含完整原始请求与故障堆栈摘要的死信持久化到 `t_msg_dead_letter` 并触发高优告警；
- 当三方短信或邮件服务商恢复后，运维调用 `POST /msg/dlq/replay?msgId=xxx`：`DeadLetterServiceImpl` 通过 CAS 抢占死信重放权（`status: 0 -> 1`），重置 `retry_count = 0, status = RETRYING`，清理潜在幂等终态缓存，并重新投递回 `retry-topic` 完成自动化补偿！

---

## 4. 还有其他方法吗？（熔断与退避重试候选方案横向对比）

### 4.1 熔断限流框架对比

| 候选框架 | 核心机制 | 优点 | 缺点 |
| :--- | :--- | :--- | :--- |
| **Netflix Hystrix** | 线程池/信号量隔离 + 熔断 | 经典微服务熔断器 | 官方已停止维护，且额外开启 Hystrix 线程池与本系统已精细调优的消费线程池重叠冗余 |
| **Resilience4j** | 函数式轻量级熔断/限流 | 轻量、无侵入、适配 Spring Boot | 缺少原生开箱即用的国内主流控制台与细粒度多维流控规则生态 |
| **Alibaba Sentinel（本方案）** | 责任链 Slot 滑动时间窗 + 慢调用/异常比例半开熔断 | **按渠道资源精准隔离、原生支持 RT 慢调用比例 + 异常比例双维度熔断、极低 CPU 开销且易对接动态规则中心** | 使用 `SphU.entry` 时需注意显式 `Tracer.trace(ex)` |

### 4.2 Kafka 退避重试实现方案对比

| 退避重试方案 | 原理 | 优点 | 缺点 |
| :--- | :--- | :--- | :--- |
| **消费端 `Thread.sleep` 退避** | 失败后在消费线程睡 5s/30s 再试 | 实现最简单 | **灾难性**：直接堵死 Kafka 消费线程，触发 `max.poll.interval.ms` Rebalance，且重启即丢 |
| **Spring Kafka `@RetryableTopic` 多级延迟 Topic** | 自动创建 `topic-retry-0`, `retry-1`... 配合消费者 `pause/resume` | 与 Spring Kafka 原生集成 | 每增加一个优先级和延迟级别就会爆炸式膨胀出几十个 Topic 和消费组，运维与监控复杂度骤增 |
| **复用自建 MySQL + Redis ZSet 定时引擎 -> 投递 `retry-topic`（本方案）** | 失败计算退避时刻写入定时表+ZSet 秒桶，到期由定时主节点投递至单一 `retry-topic` | **零线程阻塞、任意阶梯秒级精度、仅需 1 个 `retry-topic`、天然持久化防重启丢失、架构高度内聚复用** | 需确保 `t_msg_tmp_queue_timer` 支持同一 `msgId` 多次重试幂等 `upsert`（已在 SQL 层完美解决） |

---

## 5. 为什么采用这个方法？（Trade-off 权衡）

1. **为什么同时配置“慢调用比例”和“异常比例”两种熔断规则？**
   - 三方网关的故障往往分为两种形态：**硬故障**（直接返回 502/Connection Refused，此时异常比例瞬间飙升）和**软故障**（TCP 半开悬挂、网关内部死锁导致每次请求都卡 3~5 秒才返回，此时接口甚至不一定报错，但消费线程池会被彻底拖垮！）。
   - 双规则并行覆盖了硬/软两类故障：一旦通道变慢或高频报错，Sentinel 在 10 秒统计窗口内迅速熔断 15 秒，熔断期间后续消息毫秒级快速失败并转入阶梯退避队列，**保护了本机消费线程资源，又让其他正常通道（例如邮件挂了完全不影响短信和飞书！）稳如泰山**；15 秒后 Sentinel 自动进入 `HALF-OPEN` 状态放行探测请求，网关恢复即自动闭合复通！
2. **为什么要区分 `NonRetryableMsgException` 与可重试异常？**
   - 如果模板已经被删除或接收方渠道非法，重试 5 次耗时 4 分钟除了浪费算力和污染告警外毫无意义。分类异常让系统具备“智能短路直达死信”的判断力。

---

## 6. 达到了什么效果 & 个人系统设计思想沉淀

- **实际效果**：
  - 单元测试 `KafkaBackpressureIdempotentSentinelTest` 真实加载了 `SentinelRuleConfig` 并驱动 `ChannelSentinelExecutor`，实证连续三方故障触发真实 `DegradeException` 熔断；并验证了第 2 次失败精准延迟 15 秒进入 `PRIORITY_RETRY` 定时退避、第 3 次达到上限自动收敛为 `FAILED` 并生成 `DeadLetterMsgDTO` 投递 `dlq-topic`！
  - 配合 `DlqMsgConsumer` 落库与 `/msg/dlq/replay` 重放接口，形成了完整的可观测、可自愈、可人工介入的生产级容错闭环。
- **设计思想沉淀**：**“故障隔离是底线，时间换空间是智慧，架构复用是美感”**——面对外部不可控故障，用 Sentinel 熔断实现**空间隔离**（不让单个通道拖死全系统），用阶梯退避实现**时间换空间**（把瞬时故障压力平滑分散到未来恢复窗口），并通过复用定时调度引擎而非堆砌十几个延迟 Topic，保持了整个系统的简洁、优雅与高内聚。
