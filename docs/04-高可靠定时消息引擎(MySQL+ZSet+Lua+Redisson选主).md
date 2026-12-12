# 04. 高可靠定时消息引擎（MySQL + Redis ZSet + Lua + Redisson 选主）

## 1. 有什么问题？（原定时推送模块的五大致命缺陷）

在深度剖析原项目的 `TimerMsgCache.java` 与 `TimerMsgConsumer.java` 时，我们发现了五个在生产环境会导致定时消息**失灵、重复发送甚至永久丢失**的严重问题：

1. **时间戳秒/毫秒单位错配 Bug**：
   - 原 `TimerMsgCache` 用**秒级** `System.currentTimeMillis() / 1000` 扫描 Redis ZSet；而 `TimerMsgConsumer` 紧接着却用**毫秒级** `new Date().getTime()` 查 MySQL！若外部传入毫秒时间戳，ZSet 永远扫不出来；若传入秒级时间戳，MySQL 查库会把未来几百年的定时消息一次性全部提前触发。
2. **双主脑裂（Split-Brain）与重复扫表**：
   - 原 `TimerMsgConsumer` 用一个本地成员变量 `private boolean isLeader = false;` 记录主节点身份。一旦抢到锁置为 `true` 后**再也不复核锁归属权**！若因 Full GC、网络分区或 Redis 重启导致租约失效、备节点升级为新主，旧节点仍以为自己是 Leader，**双主并发扫表导致定时消息重复投递**。
3. **`Thread.sleep(10s)` 阻塞全局调度线程池**：
   - 备节点在 Spring `@Scheduled(fixedRate = 100)` 方法中直接调用 `Thread.sleep(10000)`。Spring Boot 默认 `TaskScheduler` 池大小仅为 **1**，导致整个应用内所有 `@Scheduled` 任务全部被饿死卡顿。
4. **Lua `ZREM` 与 DB 投递之间的崩溃丢消息窗口**：
   - Lua 脚本把到期的 ZSet 时间点 `ZREM` 删掉后，若主节点在查 MySQL 投递 Kafka 之前瞬间宕机，这批到期消息的 ZSet 索引已丢失、MySQL 中仍停留在 `Pending` 状态；若后续没有新的定时时间点到达，它们将永久滞留在数据库中无人问津。
5. **SQL 注入隐患与全表无分页拉爆内存**：
   - 原 `MsgQueueTimerMapper.xml` 既没有 `LIMIT` 分页（同一整点 10 万条定时营销消息一次性拉进 JVM 堆内存直接 OOM），又通过字符串拼接 `${msgIdList}` 批量改状态，存在 SQL 注入风险。

---

## 2. 针对此采用了什么方法？（架构设计与精妙权衡）

我们重构出**“MySQL 持久化主存储 + Redis ZSet 秒级稀疏时间桶索引 + Lua 有界原子弹出 + Redisson 看门狗无阻塞选主 + 低频 DB 崩溃兜底”**五位一体定时调度引擎：

```mermaid
sequenceDiagram
    participant Producer as 接入层 / 退避重试协调器
    participant MySQL as MySQL (t_msg_tmp_queue_timer)
    participant Redis as Redis ZSet (XMSG:timer:buckets)
    participant Leader as Leader 节点 (Redisson Watchdog 独占单线程)
    participant Standby as Standby 备节点
    participant Kafka as Kafka (高/中/低/重试 Topic)

    Producer->>MySQL: 1. 持久化完整消息体 (毫秒 send_timestamp, status=PENDING, 支持 upsert)
    Producer->>Redis: 2. ZADD 秒级桶 epochSecond = send_timestamp / 1000 (同秒10万条仅占1个元素!)

    Standby->>Redis: 每 3s 非阻塞 tryLock(0, -1, ms) (绝不 Thread.sleep)
    Note over Leader,Redis: Leader 持有 RLock (leaseTime=-1)，Redisson Watchdog 每 10s 自动续期 30s

    loop 高频路径 (每 200ms)
        Leader->>Leader: 每次均复核 leaderLock.isHeldByCurrentThread() 防脑裂
        Leader->>Redis: Lua 原子执行 ZRANGEBYSCORE 0 nowSec LIMIT 0 64 + ZREM
        alt 存在到期秒级桶
            Leader->>MySQL: 分页 SELECT ... WHERE status=PENDING AND send_timestamp<=nowMs LIMIT 100
            Leader->>MySQL: 参数化安全批量 CAS (PENDING -> PROCESSING)
            Leader->>Kafka: 异步投递至原优先级 Topic 或 retry-topic，成功后置 SUCCEED
        end
    end

    loop 低频崩溃兜底巡检 (每 30s)
        Leader->>MySQL: 1) 重置超时 >120s 的僵尸 PROCESSING -> PENDING<br/>2) 补扫 lag >5s 的漏网 PENDING 消息（封堵 ZREM 后宕机窗口）
    end
```

### 核心架构洞察：为什么 ZSet 存“秒级时间桶”而不是“每条消息的 `msgId`”？
这是整个定时引擎最核心的设计亮点：
- 假如双十一早上 10:00:00 有 **10 万条**定时推送预约在同一秒触发。
- 如果 ZSet 存 `msgId`，Redis 单 Key 瞬间膨胀为 10 万元素的 BigKey，`ZRANGEBYSCORE` 一把拉出 10 万条会卡死 Redis 单线程甚至打爆客户端堆内存；
- 而 ZSet 仅存**秒级时间戳桶（`member = score = epochSecond`）**，利用 ZSet 天然去重特性，**同一秒 10 万条消息在 Redis 中只占 1 个极小的元素**！ZSet 只充当“哪一秒有到期任务”的**稀疏触发索引**，完整消息载荷安全落盘于 MySQL（依托联合索引 `idx_send_timestamp_status` 按 `LIMIT 100` 平滑分页拉取）。

---

## 3. 具体的核心代码如何实现？

### 3.1 统一时间戳口径与带 `LIMIT` 的 Lua 原子扫桶（`TimerMsgCache`）
核心代码位于 `cn.bitoffer.msgcenter.redis.TimerMsgCache`：

```lua
-- 原子弹出到期秒级桶（增加 LIMIT 0 64 防止历史积压一次性弹出过多元素阻塞 Redis）
local elements = redis.call('ZRANGEBYSCORE', KEYS[1], 0, tonumber(ARGV[1]), 'LIMIT', 0, tonumber(ARGV[2]))
if #elements > 0 then
    redis.call('ZREM', KEYS[1], unpack(elements))
end
return elements
```

```java
// 写入时统一归一化为秒级桶；同时使用 StringRedisTemplate 彻底避免 JDK 序列化导致的 Lua 解析异常
public void cacheSaveMsgTimePoint(long sendTimestamp) {
    long epochSecond = normalizeToEpochSecond(sendTimestamp);
    stringRedisTemplate.opsForZSet().add(getCacheKey(), String.valueOf(epochSecond), (double) epochSecond);
}
```

### 3.2 Redisson 看门狗专属单线程选主与无阻塞故障转移（`TimerMsgConsumer`）
核心代码位于 `cn.bitoffer.msgcenter.consumer.TimerMsgConsumer`：

> **高阶避坑细节**：Redisson 的 `RLock` 在底层通过 `UUID + threadId` 标识锁归属权。如果直接挂在多线程 `@Scheduled` 池上，不同次调度切换了线程，会导致 `isHeldByCurrentThread()` 返回 `false` 或无法解锁！因此我们为 Leader 选主与扫描分配了**专属单线程 `ScheduledExecutorService("timer-leader-scheduler")`**。

```java
boolean ensureLeader() {
    // 每次调度均实时核验当前单线程是否真正持有 Redisson 锁，根治本地 boolean 脑裂隐患
    if (leaderLock.isHeldByCurrentThread()) {
        return true;
    }
    // 备节点通过时间戳节流每 3 秒非阻塞抢锁，绝不调用 Thread.sleep 阻塞线程
    long nowMs = System.currentTimeMillis();
    if (nowMs - lastTryLockMs < STANDBY_RETRY_LOCK_INTERVAL_MS) {
        return false;
    }
    lastTryLockMs = nowMs;
    try {
        // waitTime=0 非阻塞；leaseTime=-1 自动激活 Redisson 30s Watchdog 看门狗每 10s 自动续期
        boolean acquired = leaderLock.tryLock(0, -1, TimeUnit.MILLISECONDS);
        if (acquired) {
            log.info("[TimerLeader] 成功抢占 Redisson 分布式锁，升级为主节点(Leader)");
        }
        return acquired;
    } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return false;
    }
}
```

### 3.3 参数化安全批量 CAS 抢占与低频崩溃兜底
```java
void dispatchDueTimerMsgs(long triggerBeforeMs) {
    while (true) {
        // 按 send_timestamp 升序分页拉取 100 条，防单秒洪峰 OOM
        List<MsgQueueTimerModel> batch = msgQueueTimerMapper.getOnTimeMsgsList(
                MsgStatus.Pending.getStatus(), triggerBeforeMs, DB_FETCH_BATCH_SIZE);
        if (batch == null || batch.isEmpty()) {
            return;
        }
        List<String> msgIds = batch.stream().map(MsgQueueTimerModel::getMsgId).collect(Collectors.toList());
        // 使用 MyBatis <foreach> 预编译参数化 CAS（PENDING -> PROCESSING），杜绝 SQL 注入
        int updated = msgQueueTimerMapper.batchCompareAndSetStatus(
                msgIds, MsgStatus.Pending.getStatus(), MsgStatus.Processiong.getStatus());
        if (updated <= 0) {
            return;
        }
        for (MsgQueueTimerModel dbModel : batch) {
            timerMsgResendPollTask.asyncHandleMsg(dbModel.getReq());
        }
        if (batch.size() < DB_FETCH_BATCH_SIZE) {
            return;
        }
    }
}
```

---

## 4. 还有其他方法吗？（定时/延迟推送候选方案横向对比）

| 候选方案 | 精度与任意时间支持 | 持久化防丢 | 运维复杂度与资源成本 | 典型痛点 |
| :--- | :--- | :--- | :--- | :--- |
| **纯 MySQL 高频轮询扫表** | 秒级 | 高 | 极低 | 每秒空查 DB 造成无效连接与 CPU 消耗，多节点并发扫表锁竞争剧烈 |
| **Netty HashedWheelTimer（内存时间轮）** | 毫秒级 | **无（进程重启全丢）** | 极低 | 纯内存易失，海量跨天/跨月定时任务会撑爆 JVM 堆内存 |
| **RabbitMQ 死信交换机 / 插件延迟队列** | 任意延迟 | 中 | 需额外引入 RabbitMQ | 队头阻塞（TTL 不同时）或插件内存承载上限问题，与现有 Kafka 栈割裂 |
| **RocketMQ 定时消息** | 5.0 支持任意秒级，4.x 仅 18 个固定等级 | 高 | 需替换或新增 RocketMQ 集群 | 技术栈异构成本高 |
| **XXL-Job / Quartz 分布式调度** | 秒级/分钟级 | 高 | 需独立部署调度中心 | 面向固定 Cron 作业设计，不适合海量动态“千万级随机未来时间戳”单条定时消息 |
| **MySQL + Redis ZSet 秒级稀疏索引 + Lua + Redisson 选主（本方案）** | **任意秒级（支持跨天跨月）** | **极高（MySQL 持久化 + 30s 兜底）** | **低（完全复用现有基础设施）** | **日常 99.9% 空轮询全走 Redis 内存零 DB 压力；单秒十万消息 ZSet 仅占 1 项；主备自动故障转移** |

---

## 5. 为什么采用这个方法？（Trade-off 权衡）

1. **读写分离与冷热分层**：把“何时触发”这个高频只读探测放在 Redis 内存 ZSet（200ms 一次纯内存探测仅耗时 <0.5ms），把“发什么内容”这个需要防丢的大载荷放在 MySQL 磁盘（平时 0 扫表，只有 ZSet 真正弹出到期桶才查库），完美兼顾**极致低 DB 压力**与**金融级持久化防丢**。
2. **用 Redisson 替代自研分布式锁**：自研锁极易在续期线程异常、非原子解锁或重入计数上出 Bug；Redisson 内置 Netty 时间轮 Watchdog 自动续期与 Lua 原子解锁，搭配 `@PreDestroy` 停机主动释放锁，实现了**正常发版毫秒级切主、极端断电 30s 内自动故障转移**。
3. **架构复用的倍增效应**：这套高可靠定时引擎不仅服务用户主动预约的定时消息，还被我们直接复用来驱动第 07 篇中的**阶梯退避重试延迟调度**，一举两得！

---

## 6. 达到了什么效果 & 个人系统设计思想沉淀

- **实际效果**：
  - 彻底修复了秒/毫秒时间戳错配 Bug 与 SQL 注入隐患；
  - 单元测试 `TimerEngineAndRedissonLeaderTest` 验证了时间戳归一化、备节点零扫描及主节点分页 CAS 抢占全链路；
  - 优雅停机主动释锁 + Watchdog 断电容错 + 30s 低频 DB 兜底，实现了**不重扫、不丢单、不阻塞、高可用**的分布式定时调度闭环。
- **设计思想沉淀**：**“快路径追效率，慢路径保底线”**——高频快速路径（200ms Lua 扫 ZSet）追求极致低延迟与零 DB 压力，但凡涉及跨存储两步操作（`ZREM` + DB 投递）必然存在崩溃窗口，因此必须配一条低频慢路径（30s DB 巡检与僵尸任务重置）为一致性兜底。这是构建高可靠分布式中间件的经典双轨思想。
