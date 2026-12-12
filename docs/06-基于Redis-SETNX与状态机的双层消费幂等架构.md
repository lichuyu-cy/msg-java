# 06. 基于 Redis SETNX 与状态机的双层消费幂等架构

## 1. 有什么问题？（为什么 Kafka 一定会重复消费？）

在引入 Kafka 批量手动提交 Offset 后，我们守住了**“不丢消息（At-Least-Once）”**的底线，但也必然要直面分布式消息系统的硬币另一面——**重复消费**：

1. **消费者宕机窗口**：批次中前 45 条消息已经调用短信网关发成功了，第 46 条还没完成时进程突然被杀（尚未执行 `ack.acknowledge()`）。重启后 Kafka 从上一个已提交的 Offset 重新拉取这 50 条消息，前 45 条会被**再次下发**！
2. **网络抖动与 Rebalance**：消费者刚处理完并发送 `CommitOffset` 请求，网络超时或发生 Rebalance 导致分区被分配给另一台实例，新实例从旧 Offset 重新消费同一批消息，甚至出现**两台实例在同一毫秒并发消费同一条 `msgId`**！
3. **生产者重试与重试队列重放**：生产端发送 Kafka 收到超时异常后触发 `retries=3`，或退避重试定时任务被兜底巡检再次拉起，都会导致同 `msgId` 多次进入 `DealMsgManager.DealOneMsg()`。

改造前的 `DealMsgManagerImpl` 拿到 `SendMsgReq` 直接调 `msgService.pushMsg(base)`，没有任何幂等拦截。在短信/营销/财务通知场景下，重复下发不仅浪费通道费用，更会引发严重的用户客诉甚至资损误解。

---

## 2. 针对此采用了什么方法？（双层协同幂等 + 无长事务状态机）

我们设计了 **“Redis 终态快筛 + Redis `SETNX` 短期并发互斥锁 + MySQL 状态机乐观 CAS”** 三道防线协同的幂等架构：

```mermaid
flowchart TD
    In["消费线程进入 DealOneMsg(msgId)"] --> L1{"第1层: Redis 终态标记<br/>EXISTS XMSG:idempotent:done:{msgId}?"}
    L1 -->|"是 (已成功终态)"| Skip1["0 DB 查询直接幂等跳过"]
    L1 -->|"否"| L2{"第2层: Redis SETNX 并发互斥<br/>SET lock:{msgId} token NX PX 60s"}
    L2 -->|"抢锁失败 (同 msgId 正在并发执行)"| Skip2["并发重入拦截，安全跳过"]
    L2 -->|"抢锁成功"| L3{"第3层: MySQL 状态机 CAS 短事务<br/>UPDATE t_msg_record SET status=2(PROCESSING)<br/>WHERE msg_id=? AND status IN (1-PENDING, 5-RETRYING)"}
    L3 -->|"影响行数 = 0"| CheckDB["查 DB: 若已 SUCCEED 则补写 Redis 终态;<br/>若 FAILED/PROCESSING 直接幂等跳过"]
    L3 -->|"影响行数 = 1 (合法抢占执行权)"| Push["脱离 DB 事务调用 Sentinel + 三方渠道下发"]
    Push -->|"发送成功"| Succ["CAS: PROCESSING(2) -> SUCCEED(3)<br/>写入 Redis 终态(24h) + Lua 原子释锁"]
    Push -->|"失败 / 熔断"| Fail["Lua 原子释锁 + 抛给 RetryAndDlqCoordinator<br/>收敛为 RETRYING(5) 或 FAILED(4)"]
```

### 为什么必须设计“极短事务 CAS”而不是把三方调用包在数据库事务里？
- 如果采用 `BEGIN -> SELECT ... FOR UPDATE -> 调三方 HTTP/SMTP(耗时 500ms) -> UPDATE status -> COMMIT`，这 500ms 内数据库连接和 InnoDB 行锁一直被死死占着！32 个并发消费线程瞬间就能把数据库连接池拖垮。
- 我们的方案将数据库操作切分为两个 **<2ms 的独立短事务 CAS**：
  1. 发送前 CAS：`PENDING(1) / RETRYING(5) -> PROCESSING(2)`，瞬间释放 DB 连接；
  2. 脱离事务执行慢 IO 的三方下发；
  3. 发送后收敛：`PROCESSING(2) -> SUCCEED(3)` 或交由重试协调器置为 `RETRYING(5)` / `FAILED(4)`。

---

## 3. 具体的核心代码如何实现？

### 3.1 Redis 终态快筛、`SETNX` 加锁与 Lua 原子释放（`MsgIdempotentService`）
核心代码位于 `cn.bitoffer.msgcenter.idempotent.MsgIdempotentService`：

```java
// 1. 0 DB 开销终态快筛
public boolean isAlreadySucceeded(String msgId) {
    return Boolean.TRUE.equals(stringRedisTemplate.hasKey(Constants.REDIS_KEY_IDEMPOTENT_DONE_PREFIX + msgId));
}

// 2. Redis SETNX + 毫秒过期原子抢锁（防止死锁）
public boolean tryAcquireProcessingLock(String msgId, String lockToken, long leaseMs) {
    Boolean ok = stringRedisTemplate.opsForValue()
            .setIfAbsent(Constants.REDIS_KEY_IDEMPOTENT_LOCK_PREFIX + msgId, lockToken, Duration.ofMillis(leaseMs));
    return Boolean.TRUE.equals(ok);
}

// 3. Lua 原子校验 token 归属权再删除，避免 GC 超时误删其他线程的新锁
private static final String RELEASE_LOCK_LUA =
        "if redis.call('GET', KEYS[1]) == ARGV[1] then " +
        "  return redis.call('DEL', KEYS[1]) " +
        "else " +
        "  return 0 " +
        "end";
```

### 3.2 MySQL 状态机乐观 CAS SQL（`MsgRecordMapper.xml`）
```xml
<update id="compareAndSetStatus">
    update t_msg_record
    set status = #{targetStatus}
    where msg_id = #{msgId}
      and status in
    <foreach collection="expectedStatuses" item="st" open="(" separator="," close=")">
        #{st}
    </foreach>
</update>
```

### 3.3 双层幂等与状态机编排主逻辑（`DealMsgManagerImpl`）
核心代码位于 `cn.bitoffer.msgcenter.manager.DealMsgManagerImpl`：

```java
// 第 1 层：Redis 终态标记快筛
if (msgIdempotentService.isAlreadySucceeded(msgId)) {
    log.info("[Idempotent] 命中 Redis 终态成功标记，跳过重复消费 msgId={}", msgId);
    return;
}

// 第 2 层：Redis SETNX 并发互斥锁
String lockToken = Thread.currentThread().getName() + ":" + UUID.randomUUID();
if (!msgIdempotentService.tryAcquireProcessingLock(msgId, lockToken)) {
    log.warn("[Idempotent] 未抢占到 Redis SETNX 处理锁，跳过并发重入 msgId={}", msgId);
    return;
}

try {
    TemplateModel tp = templateService.GetTemplateWithCache(sendMsgReq.getTemplateId());
    if (tp == null) {
        throw new NonRetryableMsgException(ErrorCode.TEMPLATE_STATUS_ERROR, "模板不存在");
    }

    // 第 3 层：MySQL 状态机 CAS 抢占（仅 PENDING=1 或 RETRYING=5 允许跃迁至 PROCESSING=2）
    if (!claimProcessingState(msgId, sendMsgReq, tp)) {
        return;
    }

    // 脱离 DB 事务调用 Sentinel + 三方渠道下发
    channelSentinelExecutor.executeWithSentinel(channelEnum, msgService, base);

    // 状态机收敛至终态 SUCCEED(3)，回写 Redis 24h 终态缓存
    msgRecordService.compareAndSetStatus(
            msgId, Collections.singletonList(MsgStatus.Processiong.getStatus()), MsgStatus.Succeed);
    msgIdempotentService.markSucceeded(msgId);
} finally {
    // 无论成功或失败，原子释放 SETNX 锁（失败重试时才能合法再次进入）
    msgIdempotentService.releaseProcessingLock(msgId, lockToken);
}
```

---

## 4. 还有其他方法吗？（消费幂等候选方案横向对比）

| 幂等方案 | 防并发重入 | 防长期延迟重复 | DB 压力 | 关键短板 |
| :--- | :--- | :--- | :--- | :--- |
| **纯 Redis `SETNX`（不查 DB）** | 强 | **弱**（TTL 过期或 Redis 主从切换丢 Key 后失效） | 零 | 超过 TTL（或缓存淘汰）后的历史重放消息会穿透重复下发；且难以区分“执行中”与“失败待重试” |
| **纯数据库唯一索引防重表（`INSERT IGNORE`）** | 强 | 强（永久落盘） | 高（每条重复消息均打 DB） | 遇到失败需要重试时，唯一键已被占用，需要额外删除或状态位配合，退化为状态机 |
| **纯 MySQL `SELECT` + `UPDATE`（无 CAS / 无锁）** | **极差**（两线程同时读到 `PENDING` 并发发两次） | 强 | 中 | 高并发 Rebalance 下必然双发 |
| **数据库悲观行锁 `SELECT ... FOR UPDATE`** | 强 | 强 | **极高** | 事务横跨三方网络 IO，长事务瞬间耗尽 DB 连接池并引发死锁 |
| **Redis `SETNX`/终态缓存 + MySQL 状态机 CAS（本方案）** | **强** | **强（MySQL 永久持久化终态）** | **极低（99% 重复被 Redis 挡掉）** | **兼顾高并发挡量、无长事务行锁、完美兼容合法退避重试与终态绝对幂等** |

---

## 5. 为什么采用这个方法？（Trade-off 权衡）

1. **互补消除单点短板**：
   - Redis 负责**快**与**挡并发**：`done` 标记拦截短期重复投递零 DB 压力，`SETNX` 拦截毫秒级并发重入并避免数据库无谓的行锁争抢；
   - MySQL 状态机负责**准**与**持久化兜底**：哪怕 Redis 彻底重启、内存淘汰或 24 小时后运维误重放了旧 Offset，数据库里的 `status = SUCCEED(3)` 依然让 CAS 影响行数为 `0`，成为永不失守的最后防线！
2. **合法区分“并发重复”与“失败重试”**：
   - 状态机显式引入了 `RETRYING(5)` 状态：只有处于 `PENDING(1)` 或 `RETRYING(5)` 的消息才被允许跃迁到 `PROCESSING(2)`；
   - 失败时释放 `SETNX` 锁并将状态置为 `RETRYING(5)`，于是合法的退避重试可以顺利重入；而一旦成功跃迁至终态 `SUCCEED(3)`，任何后续重复消息都绝无可能再次下发！

---

## 6. 达到了什么效果 & 个人系统设计思想沉淀

- **实际效果**：
  - 单元测试 `KafkaBackpressureIdempotentSentinelTest.testDoubleLayerIdempotencyPreventsDuplicatePush` 完整覆盖了“Redis 终态短路”和“Redis 未命中但 DB 已 `SUCCEED` 触发 CAS 拦截并补写终态缓存”两大边界；
  - 结合上一篇的手动批量提交 Offset，端到端达成了**不丢、不重（Effectively-Once）**的消息投递语义。
- **设计思想沉淀**：**“状态机是分布式一致性的核心锚点”**——在充满异步重试、网络重放和并发竞争的分布式链路里，只要把核心实体的状态流转收口为一个**有向无环（终态不可逆）+ 原子 CAS 驱动的有限状态机**，一切并发乱序与重复投递都会在状态机的数学约束下自然坍缩为确定性结果。
